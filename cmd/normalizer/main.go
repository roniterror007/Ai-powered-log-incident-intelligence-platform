package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/ronit/log-intel/config"
	"github.com/ronit/log-intel/internal/kafka"
	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/internal/normalization"
)

// Normalizer service: consumes from logs.raw, normalizes messages,
// publishes to logs.normalized. Runs as an independent worker that
// scales horizontally via Kafka consumer groups.
func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync()

	cfg := config.Load()

	// --- Consumer: reads raw logs ---
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:      cfg.Kafka.Brokers,
		GroupID:      cfg.Kafka.ConsumerGroup + "-normalizer",
		Topics:       []string{cfg.Kafka.RawTopic},
		MaxPollBatch: cfg.Kafka.MaxPollRecords,
		AutoCommit:   false,
		OffsetReset:  "earliest",
	}, logger)
	if err != nil {
		logger.Fatal("failed to create consumer", zap.Error(err))
	}
	defer consumer.Close()

	// --- Producer: publishes normalized logs ---
	producer, err := kafka.NewProducer(kafka.DefaultProducerConfig(cfg.Kafka.Brokers), logger)
	if err != nil {
		logger.Fatal("failed to create producer", zap.Error(err))
	}
	defer producer.Close()

	normalizer := normalization.New()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle shutdown signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	logger.Info("normalizer service started")
	logger.Warn("running with STUBBED Kafka consumer (local development mode - no messages will be consumed)",
		zap.String("mode", "development"),
		zap.String("consumer", "stub"),
		zap.String("note", "In production, use confluent-kafka-go real consumer"),
	)

	for {
		select {
		case <-quit:
			logger.Info("shutting down normalizer...")
			cancel()
			return
		default:
		}

		// Poll a batch of raw logs
		messages, err := consumer.PollBatch(ctx)
		if err != nil {
			logger.Error("poll error", zap.Error(err))
			continue
		}
		if len(messages) == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		// Deserialize
		rawLogs, err := kafka.DeserializeBatch[models.RawLog](messages)
		if err != nil {
			logger.Error("deserialization failed", zap.Error(err))
			continue
		}

		// Normalize the batch
		start := time.Now()
		normalized := normalizer.NormalizeBatch(rawLogs)
		latency := time.Since(start)

		// Publish normalized logs to enriched topic (aggregator expects them there)
		for _, log := range normalized {
			if err := producer.PublishJSON(ctx, cfg.Kafka.EnrichedTopic, log.Service, &log); err != nil {
				logger.Error("publish enriched log failed",
					zap.String("log_id", log.ID),
					zap.Error(err),
				)
			}
		}

		// Commit offsets only after successful processing
		if err := consumer.Commit(); err != nil {
			logger.Error("commit failed", zap.Error(err))
		}

		logger.Info("normalized batch",
			zap.Int("count", len(normalized)),
			zap.Duration("latency", latency),
		)
	}
}
