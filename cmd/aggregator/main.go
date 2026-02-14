package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/ronit/log-intel/config"
	"github.com/ronit/log-intel/internal/aggregation"
	"github.com/ronit/log-intel/internal/kafka"
	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/internal/search"
	"github.com/ronit/log-intel/internal/vectordb"
)

// Aggregator service: consumes enriched logs, clusters into incidents,
// stores in OpenSearch. This is the final stage of the pipeline.
func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync()

	cfg := config.Load()

	// --- Consumer: reads enriched logs ---
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:      cfg.Kafka.Brokers,
		GroupID:      cfg.Kafka.ConsumerGroup + "-aggregator",
		Topics:       []string{cfg.Kafka.EnrichedTopic},
		MaxPollBatch: cfg.Kafka.MaxPollRecords,
		AutoCommit:   false,
		OffsetReset:  "earliest",
	}, logger)
	if err != nil {
		logger.Fatal("failed to create consumer", zap.Error(err))
	}
	defer consumer.Close()

	// --- Vector Store ---
	vs, err := vectordb.NewVectorStore(
		cfg.Qdrant.Host, cfg.Qdrant.Port, cfg.Qdrant.VectorSize,
		cfg.Qdrant.CollectionName, logger,
	)
	if err != nil {
		logger.Fatal("failed to create vector store", zap.Error(err))
	}
	defer vs.Close()

	// --- OpenSearch ---
	osClient, err := search.NewClient(
		cfg.OpenSearch.Addresses, cfg.OpenSearch.Username,
		cfg.OpenSearch.Password, cfg.OpenSearch.Index, logger,
	)
	if err != nil {
		logger.Fatal("failed to create opensearch client", zap.Error(err))
	}

	// --- Clusterer ---
	clusterer := aggregation.NewClusterer(vs, aggregation.DefaultClustererConfig(), logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	logger.Info("aggregator service started")

	for {
		select {
		case <-quit:
			logger.Info("shutting down aggregator...")
			cancel()
			return
		default:
		}

		messages, err := consumer.PollBatch(ctx)
		if err != nil {
			logger.Error("poll error", zap.Error(err))
			continue
		}
		if len(messages) == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		enrichedLogs, err := kafka.DeserializeBatch[models.EnrichedLog](messages)
		if err != nil {
			logger.Error("deserialization failed", zap.Error(err))
			continue
		}

		// Store logs in OpenSearch (never skip — "never drop logs" invariant)
		if err := osClient.BulkIndex(ctx, enrichedLogs); err != nil {
			logger.Error("opensearch bulk index failed", zap.Error(err))
			// Don't commit — retry on next poll
			continue
		}

		// Store vectors in Qdrant (best-effort — skip if unavailable)
		points := make([]vectordb.VectorPoint, 0, len(enrichedLogs))
		for _, log := range enrichedLogs {
			if log.Embedding != nil {
				points = append(points, vectordb.VectorPoint{
					ID:     log.ID,
					Vector: log.Embedding,
					Payload: vectordb.LogPayload(
						log.ID, log.Service, string(log.Severity),
						log.NormalizedMessage, log.Timestamp,
					),
				})
			}
		}
		if len(points) > 0 {
			if err := vs.Upsert(ctx, points); err != nil {
				logger.Warn("vector store upsert failed (degraded mode)", zap.Error(err))
			}
		}

		// Cluster into incidents
		incidents := clusterer.ClusterLogs(ctx, enrichedLogs)
		if len(incidents) > 0 {
			logger.Info("incidents updated",
				zap.Int("count", len(incidents)),
			)
		}


		if err := consumer.Commit(); err != nil {
			logger.Error("commit failed", zap.Error(err))
		}
	}
}
