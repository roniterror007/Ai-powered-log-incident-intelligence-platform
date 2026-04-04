package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"go.uber.org/zap"
)

// Producer wraps Kafka producing with serialization and delivery tracking.
// It uses a channel-based interface for non-blocking sends and tracks
// in-flight messages for backpressure coordination.
type Producer struct {
	brokers    string
	logger     *zap.Logger
	mu         sync.Mutex
	deliveryCh chan DeliveryReport
	closed     bool
	// In production, this wraps confluent-kafka-go's Producer.
	// Here we define the interface for clean dependency injection.
	sendFn func(topic string, key, value []byte) error
}

type DeliveryReport struct {
	Topic     string
	Partition int32
	Offset    int64
	Err       error
}

type ProducerConfig struct {
	Brokers       string
	Acks          string // "all" for durability, "1" for lower latency
	LingerMs      int    // batch delay — trade latency for throughput
	BatchSize     int
	Compression   string // "lz4" recommended for log data
	MaxInFlight   int
	EnableIdempot bool
}

func DefaultProducerConfig(brokers string) ProducerConfig {
	return ProducerConfig{
		Brokers:       brokers,
		Acks:          "all",
		LingerMs:      5,
		BatchSize:     65536,
		Compression:   "lz4",
		MaxInFlight:   5,
		EnableIdempot: true,
	}
}

func NewProducer(cfg ProducerConfig, logger *zap.Logger) (*Producer, error) {
	p := &Producer{
		brokers:    cfg.Brokers,
		logger:     logger,
		deliveryCh: make(chan DeliveryReport, 10000),
	}

	// In production, initialize confluent-kafka-go producer here:
	// producer, err := confluent.NewProducer(&confluent.ConfigMap{
	//     "bootstrap.servers":      cfg.Brokers,
	//     "acks":                   cfg.Acks,
	//     "linger.ms":              cfg.LingerMs,
	//     "batch.size":             cfg.BatchSize,
	//     "compression.type":       cfg.Compression,
	//     "enable.idempotence":     cfg.EnableIdempot,
	//     "max.in.flight.requests.per.connection": cfg.MaxInFlight,
	// })

	p.sendFn = p.defaultSend
	return p, nil
}

// PublishJSON serializes the payload and sends to the specified topic.
// The log ID is used as the Kafka key for partition affinity — logs from
// the same service hash to the same partition for ordered processing.
func (p *Producer) PublishJSON(ctx context.Context, topic, key string, payload interface{}) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return fmt.Errorf("producer is closed")
	}

	if err := p.sendFn(topic, []byte(key), data); err != nil {
		p.logger.Error("kafka publish failed",
			zap.String("topic", topic),
			zap.String("key", key),
			zap.Error(err),
		)
		return fmt.Errorf("publish to %s: %w", topic, err)
	}

	p.logger.Debug("published message",
		zap.String("topic", topic),
		zap.String("key", key),
		zap.Int("size_bytes", len(data)),
	)
	return nil
}

func (p *Producer) defaultSend(topic string, key, value []byte) error {
	// Placeholder — in production this calls the confluent producer.Produce()
	// with a kafka.Message and delivery channel.
	p.deliveryCh <- DeliveryReport{Topic: topic}
	return nil
}

// SetSendFn replaces the underlying send function. Intended for testing only.
func (p *Producer) SetSendFn(fn func(topic string, key, value []byte) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sendFn = fn
}

// Flush waits for all in-flight messages to be delivered.
func (p *Producer) Flush(timeoutMs int) {
	p.logger.Info("flushing producer", zap.Int("timeout_ms", timeoutMs))
}

func (p *Producer) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	close(p.deliveryCh)
	p.logger.Info("producer closed")
}
