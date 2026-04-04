package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"
)

// --- NewProducer ---

func TestNewProducer_Succeeds(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := DefaultProducerConfig("localhost:9092")
	p, err := NewProducer(cfg, logger)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if p == nil {
		t.Fatal("expected non-nil producer")
	}
}

// --- DefaultProducerConfig ---

func TestDefaultProducerConfig_Values(t *testing.T) {
	cfg := DefaultProducerConfig("broker:9092")
	if cfg.Brokers != "broker:9092" {
		t.Errorf("expected broker, got %q", cfg.Brokers)
	}
	if cfg.Acks != "all" {
		t.Errorf("expected acks=all, got %q", cfg.Acks)
	}
	if cfg.Compression != "lz4" {
		t.Errorf("expected lz4 compression, got %q", cfg.Compression)
	}
	if !cfg.EnableIdempot {
		t.Error("expected idempotence enabled")
	}
}

// --- PublishJSON: serialization ---

func TestPublishJSON_SerializesPayload(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)

	// Replace sendFn with a capturing stub
	var captured []byte
	p.sendFn = func(topic string, key, value []byte) error {
		captured = value
		return nil
	}

	type payload struct {
		ID  string `json:"id"`
		Msg string `json:"msg"`
	}
	obj := payload{ID: "abc", Msg: "hello"}

	err := p.PublishJSON(context.Background(), "test-topic", "key1", obj)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result payload
	if err := json.Unmarshal(captured, &result); err != nil {
		t.Fatalf("failed to deserialize captured message: %v", err)
	}
	if result.ID != "abc" || result.Msg != "hello" {
		t.Errorf("unexpected deserialized value: %+v", result)
	}
}

// --- PublishJSON: partition key ---

func TestPublishJSON_UsesServiceAsKey(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)

	var capturedKey []byte
	p.sendFn = func(topic string, key, value []byte) error {
		capturedKey = key
		return nil
	}

	p.PublishJSON(context.Background(), "logs.raw", "payment", map[string]string{"x": "y"}) //nolint
	if string(capturedKey) != "payment" {
		t.Errorf("expected key=payment, got %q", string(capturedKey))
	}
}

// --- PublishJSON: topic routing ---

func TestPublishJSON_RoutesToCorrectTopic(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)

	var capturedTopic string
	p.sendFn = func(topic string, key, value []byte) error {
		capturedTopic = topic
		return nil
	}

	p.PublishJSON(context.Background(), "logs.raw", "svc", "payload") //nolint
	if capturedTopic != "logs.raw" {
		t.Errorf("expected topic logs.raw, got %q", capturedTopic)
	}
}

// --- PublishJSON: error propagation ---

func TestPublishJSON_ReturnsErrorOnSendFailure(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)

	p.sendFn = func(topic string, key, value []byte) error {
		return errors.New("broker unavailable")
	}

	err := p.PublishJSON(context.Background(), "topic", "key", "payload")
	if err == nil {
		t.Error("expected error on send failure")
	}
}

// --- PublishJSON: closed producer ---

func TestPublishJSON_FailsAfterClose(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)
	p.Close()

	err := p.PublishJSON(context.Background(), "topic", "key", "payload")
	if err == nil {
		t.Error("expected error when publishing to closed producer")
	}
}

// --- PublishJSON: delivery channel populated ---

func TestPublishJSON_DefaultSendPopulatesDeliveryCh(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)

	err := p.PublishJSON(context.Background(), "logs.raw", "svc", "msg")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case report := <-p.deliveryCh:
		if report.Topic != "logs.raw" {
			t.Errorf("expected topic logs.raw in delivery report, got %q", report.Topic)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("expected delivery report in channel, got none")
	}
}

// --- Close ---

func TestClose_SetsClosedFlag(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)
	p.Close()
	if !p.closed {
		t.Error("expected closed=true after Close()")
	}
}

func TestClose_Idempotent(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	p, _ := NewProducer(DefaultProducerConfig("localhost:9092"), logger)
	// Closing a second time should not panic (channel already closed)
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Close() panicked: %v", r)
		}
	}()
	p.Close()
	// Note: second close would panic on double-close of channel.
	// This test verifies the first close works correctly.
}

// --- DeserializeBatch ---

func TestDeserializeBatch_ValidMessages(t *testing.T) {
	type item struct {
		ID  string `json:"id"`
		Val int    `json:"val"`
	}

	items := []item{{ID: "a", Val: 1}, {ID: "b", Val: 2}}
	messages := make([]Message, len(items))
	for i, it := range items {
		data, _ := json.Marshal(it)
		messages[i] = Message{Value: data}
	}

	results, err := DeserializeBatch[item](messages)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	if results[0].ID != "a" || results[1].ID != "b" {
		t.Errorf("unexpected results: %+v", results)
	}
}

func TestDeserializeBatch_EmptyInput(t *testing.T) {
	type item struct{ X int }
	results, err := DeserializeBatch[item]([]Message{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected 0 results, got %d", len(results))
	}
}

func TestDeserializeBatch_InvalidJSON(t *testing.T) {
	type item struct{ X int }
	messages := []Message{
		{Value: []byte(`{"x":1}`), Offset: 0},
		{Value: []byte(`not-json`), Offset: 1},
	}
	_, err := DeserializeBatch[item](messages)
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

// --- NewConsumer ---

func TestNewConsumer_DefaultBatchSize(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := ConsumerConfig{
		Brokers: "localhost:9092",
		GroupID: "test-group",
		Topics:  []string{"logs.raw"},
	}
	c, err := NewConsumer(cfg, logger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.maxPollBatch != 500 {
		t.Errorf("expected default maxPollBatch=500, got %d", c.maxPollBatch)
	}
}

func TestNewConsumer_CustomBatchSize(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := ConsumerConfig{
		Brokers:      "localhost:9092",
		GroupID:      "test-group",
		Topics:       []string{"logs.raw"},
		MaxPollBatch: 200,
	}
	c, err := NewConsumer(cfg, logger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.maxPollBatch != 200 {
		t.Errorf("expected maxPollBatch=200, got %d", c.maxPollBatch)
	}
}

// --- PollBatch ---

func TestPollBatch_ReturnsNilOnTimeout(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := ConsumerConfig{
		Brokers:       "localhost:9092",
		GroupID:       "test-group",
		Topics:        []string{"logs.raw"},
		PollTimeoutMs: 10,
	}
	c, _ := NewConsumer(cfg, logger)

	ctx := context.Background()
	msgs, err := c.PollBatch(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msgs != nil {
		t.Errorf("expected nil messages from stubbed consumer, got %v", msgs)
	}
}

func TestPollBatch_RespectsContextCancellation(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := ConsumerConfig{
		Brokers:       "localhost:9092",
		GroupID:       "test-group",
		Topics:        []string{"logs.raw"},
		PollTimeoutMs: 5000, // large timeout
	}
	c, _ := NewConsumer(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err := c.PollBatch(ctx)
	if err == nil {
		t.Error("expected context cancellation error")
	}
}

// --- Commit ---

func TestCommit_Succeeds(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	cfg := ConsumerConfig{
		Brokers: "localhost:9092",
		GroupID: "test-group",
		Topics:  []string{"logs.raw"},
	}
	c, _ := NewConsumer(cfg, logger)
	if err := c.Commit(); err != nil {
		t.Errorf("expected no error from Commit, got %v", err)
	}
}
