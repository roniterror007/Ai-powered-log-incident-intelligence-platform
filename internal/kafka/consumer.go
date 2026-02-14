package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/zap"
)

// Consumer reads batches of messages from Kafka topics.
// It supports manual offset commits for at-least-once delivery —
// offsets are only committed after downstream processing succeeds.
type Consumer struct {
	brokers       string
	groupID       string
	topics        []string
	logger        *zap.Logger
	maxPollBatch  int
	pollTimeout   time.Duration
	// In production: wraps confluent-kafka-go Consumer
}

type ConsumerConfig struct {
	Brokers        string
	GroupID        string
	Topics         []string
	MaxPollBatch   int
	PollTimeoutMs  int
	AutoCommit     bool   // false for at-least-once
	OffsetReset    string // "earliest" to not miss messages
}

type Message struct {
	Topic     string
	Key       []byte
	Value     []byte
	Partition int32
	Offset    int64
	Timestamp time.Time
}

func NewConsumer(cfg ConsumerConfig, logger *zap.Logger) (*Consumer, error) {
	if cfg.MaxPollBatch == 0 {
		cfg.MaxPollBatch = 500
	}
	if cfg.PollTimeoutMs == 0 {
		cfg.PollTimeoutMs = 100
	}

	c := &Consumer{
		brokers:      cfg.Brokers,
		groupID:      cfg.GroupID,
		topics:       cfg.Topics,
		logger:       logger,
		maxPollBatch: cfg.MaxPollBatch,
		pollTimeout:  time.Duration(cfg.PollTimeoutMs) * time.Millisecond,
	}

	// In production:
	// consumer, err := confluent.NewConsumer(&confluent.ConfigMap{
	//     "bootstrap.servers":  cfg.Brokers,
	//     "group.id":           cfg.GroupID,
	//     "auto.offset.reset":  cfg.OffsetReset,
	//     "enable.auto.commit": cfg.AutoCommit,
	//     "max.poll.records":   cfg.MaxPollBatch,
	// })
	// consumer.SubscribeTopics(cfg.Topics, nil)

	logger.Info("consumer initialized",
		zap.String("group", cfg.GroupID),
		zap.Strings("topics", cfg.Topics),
	)
	return c, nil
}

// PollBatch reads up to maxPollBatch messages. Returns when the batch is full
// or the poll timeout expires — whichever comes first.
//
// NOTE: Kafka polling is intentionally STUBBED for local development.
// In production, this calls consumer.Poll() via confluent-kafka-go
// to fetch real messages from the broker.
// For local testing with this stub implementation, integrate with a real Kafka client.
func (c *Consumer) PollBatch(ctx context.Context) ([]Message, error) {
	c.logger.Debug("PollBatch called (stubbed consumer - no messages available)")

	// Simulate consumer timeout - no messages in stubbed mode
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(c.pollTimeout):
		return nil, nil
	}
}

// Commit manually commits offsets after processing succeeds.
func (c *Consumer) Commit() error {
	// In production: _, err := consumer.Commit()
	c.logger.Debug("offsets committed")
	return nil
}

// DeserializeBatch unmarshals a batch of messages into the target type.
func DeserializeBatch[T any](messages []Message) ([]T, error) {
	results := make([]T, 0, len(messages))
	for _, msg := range messages {
		var item T
		if err := json.Unmarshal(msg.Value, &item); err != nil {
			return nil, fmt.Errorf("deserialize message at offset %d: %w", msg.Offset, err)
		}
		results = append(results, item)
	}
	return results, nil
}

func (c *Consumer) Close() {
	c.logger.Info("consumer closed", zap.String("group", c.groupID))
}
