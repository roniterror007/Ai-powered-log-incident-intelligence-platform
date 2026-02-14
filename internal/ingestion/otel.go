package ingestion

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/internal/kafka"
	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/pkg/backpressure"
)

// OTELReceiver accepts logs via OpenTelemetry's OTLP protocol (gRPC).
// This enables any OTEL-instrumented application to ship logs directly
// without modifying their logging code.
type OTELReceiver struct {
	producer     *kafka.Producer
	backpressure *backpressure.Controller
	rawTopic     string
	logger       *zap.Logger
}

// OTELLogRecord represents an incoming OTLP log record.
// In production, this maps from plog.LogRecord in the OTEL collector SDK.
type OTELLogRecord struct {
	Timestamp       time.Time
	SeverityText    string
	SeverityNumber  int32
	Body            string
	Attributes      map[string]string
	Resource        map[string]string
	TraceID         string
	SpanID          string
}

func NewOTELReceiver(producer *kafka.Producer, bp *backpressure.Controller, rawTopic string, logger *zap.Logger) *OTELReceiver {
	return &OTELReceiver{
		producer:     producer,
		backpressure: bp,
		rawTopic:     rawTopic,
		logger:       logger,
	}
}

// ExportLogs implements the OTLP log exporter interface.
// Converts OTEL log records to our internal format and publishes to Kafka.
func (r *OTELReceiver) ExportLogs(ctx context.Context, records []OTELLogRecord) error {
	if !r.backpressure.Acquire(len(records)) {
		return fmt.Errorf("backpressure: system at capacity")
	}

	for _, record := range records {
		raw := models.RawLog{
			ID:        uuid.New().String(),
			Timestamp: record.Timestamp,
			Service:   record.Resource["service.name"],
			Severity:  mapOTELSeverity(record.SeverityNumber),
			Message:   record.Body,
			TraceID:   record.TraceID,
			SpanID:    record.SpanID,
			Labels:    record.Attributes,
		}

		if raw.Service == "" {
			raw.Service = "unknown"
		}

		if err := r.producer.PublishJSON(ctx, r.rawTopic, raw.Service, &raw); err != nil {
			r.backpressure.Release(1)
			r.logger.Error("failed to publish OTEL log",
				zap.String("trace_id", record.TraceID),
				zap.Error(err),
			)
			continue
		}
	}

	r.logger.Debug("exported OTEL logs", zap.Int("count", len(records)))
	return nil
}

// mapOTELSeverity converts OTEL severity numbers to our severity levels.
// OTEL severity: 1-4=TRACE, 5-8=DEBUG, 9-12=INFO, 13-16=WARN, 17-20=ERROR, 21-24=FATAL
func mapOTELSeverity(severityNumber int32) models.Severity {
	switch {
	case severityNumber <= 8:
		return models.SeverityDebug
	case severityNumber <= 12:
		return models.SeverityInfo
	case severityNumber <= 16:
		return models.SeverityWarning
	case severityNumber <= 20:
		return models.SeverityError
	default:
		return models.SeverityCritical
	}
}
