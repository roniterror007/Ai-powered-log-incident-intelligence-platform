package models

import (
	"time"

	"github.com/google/uuid"
)

type Severity string

const (
	SeverityDebug    Severity = "debug"
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityError    Severity = "error"
	SeverityCritical Severity = "critical"
)

// RawLog is the unprocessed log entry as received from producers.
type RawLog struct {
	ID        string            `json:"id"`
	Timestamp time.Time         `json:"timestamp"`
	Service   string            `json:"service"`
	Severity  Severity          `json:"severity"`
	Message   string            `json:"message"`
	Host      string            `json:"host,omitempty"`
	TraceID   string            `json:"trace_id,omitempty"`
	SpanID    string            `json:"span_id,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
}

// NormalizedLog is a cleaned log entry ready for embedding and storage.
type NormalizedLog struct {
	ID                string            `json:"id"`
	Timestamp         time.Time         `json:"timestamp"`
	Service           string            `json:"service"`
	Severity          Severity          `json:"severity"`
	RawMessage        string            `json:"raw_message"`
	NormalizedMessage string            `json:"normalized_message"`
	Host              string            `json:"host,omitempty"`
	TraceID           string            `json:"trace_id,omitempty"`
	SpanID            string            `json:"span_id,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
}

// EnrichedLog includes the embedding vector and anomaly score.
type EnrichedLog struct {
	NormalizedLog
	Embedding    []float32 `json:"embedding,omitempty"`
	AnomalyScore float64   `json:"anomaly_score"`
	ClusterID    string    `json:"cluster_id,omitempty"`
}

// Incident groups related logs into a single actionable event.
type Incident struct {
	ID           string    `json:"id"`
	Summary      string    `json:"summary"`
	Services     []string  `json:"services"`
	Severity     Severity  `json:"severity"`
	FirstSeen    time.Time `json:"first_seen"`
	LastSeen     time.Time `json:"last_seen"`
	LogCount     int       `json:"log_count"`
	SampleLogIDs []string  `json:"sample_log_ids"`
	Status       string    `json:"status"` // open, acknowledged, resolved
	ClusterID    string    `json:"cluster_id"`
}

// NewRawLog creates a RawLog with a generated ID and current timestamp if not set.
func NewRawLog(service, message string, severity Severity) RawLog {
	return RawLog{
		ID:        uuid.New().String(),
		Timestamp: time.Now().UTC(),
		Service:   service,
		Severity:  severity,
		Message:   message,
		Labels:    make(map[string]string),
	}
}

// IngestRequest is the HTTP request body for log ingestion.
type IngestRequest struct {
	Logs []RawLog `json:"logs" binding:"required,min=1"`
}

// IngestResponse acknowledges ingestion with counts.
type IngestResponse struct {
	Accepted int    `json:"accepted"`
	Status   string `json:"status"`
}

// QueryRequest is for searching logs.
type QueryRequest struct {
	Query    string   `json:"query"`
	Services []string `json:"services,omitempty"`
	Severity Severity `json:"severity,omitempty"`
	From     string   `json:"from,omitempty"`
	To       string   `json:"to,omitempty"`
	Limit    int      `json:"limit,omitempty"`
}

// SemanticSearchRequest uses vector similarity for searching.
type SemanticSearchRequest struct {
	Text     string   `json:"text"`
	TopK     int      `json:"top_k,omitempty"`
	Services []string `json:"services,omitempty"`
}
