package models

import (
	"testing"
	"time"
)

// --- NewRawLog ---

func TestNewRawLog_SetsIDAndTimestamp(t *testing.T) {
	log := NewRawLog("payment", "connection refused", SeverityError)
	if log.ID == "" {
		t.Error("expected non-empty ID")
	}
	if log.Timestamp.IsZero() {
		t.Error("expected non-zero timestamp")
	}
}

func TestNewRawLog_SetsService(t *testing.T) {
	log := NewRawLog("auth", "token expired", SeverityWarning)
	if log.Service != "auth" {
		t.Errorf("expected service=auth, got %q", log.Service)
	}
}

func TestNewRawLog_SetsMessage(t *testing.T) {
	msg := "database connection failed"
	log := NewRawLog("db", msg, SeverityError)
	if log.Message != msg {
		t.Errorf("expected message=%q, got %q", msg, log.Message)
	}
}

func TestNewRawLog_SetsSeverity(t *testing.T) {
	log := NewRawLog("svc", "msg", SeverityCritical)
	if log.Severity != SeverityCritical {
		t.Errorf("expected severity=critical, got %q", log.Severity)
	}
}

func TestNewRawLog_InitializesLabels(t *testing.T) {
	log := NewRawLog("svc", "msg", SeverityInfo)
	if log.Labels == nil {
		t.Error("expected non-nil Labels map")
	}
}

func TestNewRawLog_UniqueIDs(t *testing.T) {
	log1 := NewRawLog("svc", "msg", SeverityInfo)
	log2 := NewRawLog("svc", "msg", SeverityInfo)
	if log1.ID == log2.ID {
		t.Error("expected different IDs for different NewRawLog calls")
	}
}

func TestNewRawLog_TimestampIsRecent(t *testing.T) {
	before := time.Now().Add(-time.Second)
	log := NewRawLog("svc", "msg", SeverityInfo)
	after := time.Now().Add(time.Second)

	if log.Timestamp.Before(before) || log.Timestamp.After(after) {
		t.Errorf("timestamp %v not in expected range", log.Timestamp)
	}
}

// --- Severity constants ---

func TestSeverity_Values(t *testing.T) {
	tests := []struct {
		name     string
		severity Severity
		want     string
	}{
		{"debug", SeverityDebug, "debug"},
		{"info", SeverityInfo, "info"},
		{"warning", SeverityWarning, "warning"},
		{"error", SeverityError, "error"},
		{"critical", SeverityCritical, "critical"},
	}
	for _, tt := range tests {
		if string(tt.severity) != tt.want {
			t.Errorf("%s: expected %q, got %q", tt.name, tt.want, tt.severity)
		}
	}
}

// --- IngestRequest / IngestResponse ---

func TestIngestRequest_HasLogsField(t *testing.T) {
	req := IngestRequest{
		Logs: []RawLog{
			NewRawLog("svc", "msg", SeverityInfo),
		},
	}
	if len(req.Logs) != 1 {
		t.Errorf("expected 1 log, got %d", len(req.Logs))
	}
}

func TestIngestResponse_Fields(t *testing.T) {
	resp := IngestResponse{Accepted: 5, Status: "queued"}
	if resp.Accepted != 5 {
		t.Errorf("expected accepted=5, got %d", resp.Accepted)
	}
	if resp.Status != "queued" {
		t.Errorf("expected status=queued, got %q", resp.Status)
	}
}

// --- NormalizedLog ---

func TestNormalizedLog_CanBeConstructed(t *testing.T) {
	ts := time.Now().UTC()
	nl := NormalizedLog{
		ID:                "id-1",
		Timestamp:         ts,
		Service:           "payment",
		Severity:          SeverityError,
		RawMessage:        "raw message 192.168.1.1",
		NormalizedMessage: "normalized message <ip>",
	}
	if nl.ID != "id-1" {
		t.Errorf("expected id-1, got %q", nl.ID)
	}
	if nl.NormalizedMessage != "normalized message <ip>" {
		t.Errorf("unexpected normalized message: %q", nl.NormalizedMessage)
	}
}

// --- EnrichedLog ---

func TestEnrichedLog_EmbeddingField(t *testing.T) {
	el := EnrichedLog{
		NormalizedLog: NormalizedLog{ID: "el-1", Service: "svc"},
		Embedding:     []float32{0.1, 0.2, 0.3},
		AnomalyScore:  0.95,
	}
	if len(el.Embedding) != 3 {
		t.Errorf("expected 3 embedding dims, got %d", len(el.Embedding))
	}
	if el.AnomalyScore != 0.95 {
		t.Errorf("expected anomaly score 0.95, got %f", el.AnomalyScore)
	}
}

// --- Incident ---

func TestIncident_CanBeConstructed(t *testing.T) {
	now := time.Now()
	inc := Incident{
		ID:           "inc-1",
		Summary:      "[payment] db timeout",
		Services:     []string{"payment"},
		Severity:     SeverityCritical,
		FirstSeen:    now,
		LastSeen:     now,
		LogCount:     10,
		SampleLogIDs: []string{"log-1", "log-2"},
		Status:       "open",
		ClusterID:    "cluster-abc",
	}

	if inc.ID != "inc-1" {
		t.Errorf("expected id=inc-1, got %q", inc.ID)
	}
	if inc.LogCount != 10 {
		t.Errorf("expected log_count=10, got %d", inc.LogCount)
	}
	if len(inc.Services) != 1 || inc.Services[0] != "payment" {
		t.Errorf("unexpected services: %v", inc.Services)
	}
}

// --- QueryRequest ---

func TestQueryRequest_Fields(t *testing.T) {
	q := QueryRequest{
		Query:    "database timeout",
		Severity: SeverityError,
		Limit:    20,
	}
	if q.Query != "database timeout" {
		t.Errorf("unexpected query: %q", q.Query)
	}
	if q.Severity != SeverityError {
		t.Errorf("unexpected severity: %q", q.Severity)
	}
}

// --- SemanticSearchRequest ---

func TestSemanticSearchRequest_Fields(t *testing.T) {
	req := SemanticSearchRequest{
		Text: "database connection problems",
		TopK: 10,
	}
	if req.Text != "database connection problems" {
		t.Errorf("unexpected text: %q", req.Text)
	}
	if req.TopK != 10 {
		t.Errorf("expected topK=10, got %d", req.TopK)
	}
}
