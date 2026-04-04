package vectordb

import (
	"context"
	"testing"
	"time"

	"go.uber.org/zap"
)

func newTestVectorStore(t *testing.T) *VectorStore {
	t.Helper()
	logger, _ := zap.NewDevelopment()
	vs, err := NewVectorStore("localhost", 6334, 384, "test", logger)
	if err != nil {
		t.Fatalf("failed to create vector store: %v", err)
	}
	return vs
}

// --- NewVectorStore ---

func TestNewVectorStore_Succeeds(t *testing.T) {
	vs := newTestVectorStore(t)
	if vs == nil {
		t.Fatal("expected non-nil vector store")
	}
}

func TestNewVectorStore_StoresConfig(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	vs, _ := NewVectorStore("qdrant-host", 6335, 128, "logs", logger)
	if vs.host != "qdrant-host" {
		t.Errorf("expected host=qdrant-host, got %q", vs.host)
	}
	if vs.port != 6335 {
		t.Errorf("expected port=6335, got %d", vs.port)
	}
	if vs.vectorSize != 128 {
		t.Errorf("expected vectorSize=128, got %d", vs.vectorSize)
	}
	if vs.collection != "logs" {
		t.Errorf("expected collection=logs, got %q", vs.collection)
	}
}

// --- EnsureCollection ---

func TestEnsureCollection_Succeeds(t *testing.T) {
	vs := newTestVectorStore(t)
	if err := vs.EnsureCollection(context.Background()); err != nil {
		t.Errorf("expected no error from EnsureCollection, got %v", err)
	}
}

// --- Upsert ---

func TestUpsert_EmptyPointsNoError(t *testing.T) {
	vs := newTestVectorStore(t)
	if err := vs.Upsert(context.Background(), []VectorPoint{}); err != nil {
		t.Errorf("expected no error for empty upsert, got %v", err)
	}
}

func TestUpsert_WithPoints(t *testing.T) {
	vs := newTestVectorStore(t)
	points := []VectorPoint{
		{
			ID:      "log-1",
			Vector:  make([]float32, 384),
			Payload: map[string]interface{}{"service": "payment"},
		},
		{
			ID:      "log-2",
			Vector:  make([]float32, 384),
			Payload: map[string]interface{}{"service": "orders"},
		},
	}
	if err := vs.Upsert(context.Background(), points); err != nil {
		t.Errorf("unexpected error from Upsert: %v", err)
	}
}

// --- Search ---

func TestSearch_ReturnsEmptyResultsInStub(t *testing.T) {
	vs := newTestVectorStore(t)
	query := make([]float32, 384)
	results, err := vs.Search(context.Background(), query, 10, map[string]string{})
	if err != nil {
		t.Errorf("unexpected error from Search: %v", err)
	}
	// Stub returns empty slice
	if results == nil {
		t.Error("expected non-nil result slice")
	}
}

func TestSearch_DefaultTopK(t *testing.T) {
	vs := newTestVectorStore(t)
	// topK=0 should default to 10 (no panic)
	results, err := vs.Search(context.Background(), make([]float32, 384), 0, nil)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if results == nil {
		t.Error("expected non-nil result slice")
	}
}

func TestSearch_WithFilters(t *testing.T) {
	vs := newTestVectorStore(t)
	filters := map[string]string{
		"service":  "payment",
		"severity": "error",
	}
	_, err := vs.Search(context.Background(), make([]float32, 384), 5, filters)
	if err != nil {
		t.Errorf("unexpected error with filters: %v", err)
	}
}

// --- FindSimilar ---

func TestFindSimilar_Succeeds(t *testing.T) {
	vs := newTestVectorStore(t)
	results, err := vs.FindSimilar(context.Background(), "log-123", 5)
	if err != nil {
		t.Errorf("unexpected error from FindSimilar: %v", err)
	}
	if results == nil {
		t.Error("expected non-nil result slice")
	}
}

// --- Ping ---

func TestPing_Succeeds(t *testing.T) {
	vs := newTestVectorStore(t)
	if err := vs.Ping(context.Background()); err != nil {
		t.Errorf("unexpected error from Ping: %v", err)
	}
}

// --- Close ---

func TestClose_Succeeds(t *testing.T) {
	vs := newTestVectorStore(t)
	if err := vs.Close(); err != nil {
		t.Errorf("unexpected error from Close: %v", err)
	}
}

// --- LogPayload ---

func TestLogPayload_ContainsExpectedFields(t *testing.T) {
	ts := time.Date(2024, 1, 15, 10, 0, 0, 0, time.UTC)
	payload := LogPayload("log-1", "payment", "error", "db timeout", ts)

	if payload["log_id"] != "log-1" {
		t.Errorf("expected log_id=log-1, got %v", payload["log_id"])
	}
	if payload["service"] != "payment" {
		t.Errorf("expected service=payment, got %v", payload["service"])
	}
	if payload["severity"] != "error" {
		t.Errorf("expected severity=error, got %v", payload["severity"])
	}
	if payload["message"] != "db timeout" {
		t.Errorf("expected message=db timeout, got %v", payload["message"])
	}
	if payload["timestamp"] != ts.Unix() {
		t.Errorf("expected timestamp=%d, got %v", ts.Unix(), payload["timestamp"])
	}
}

// --- buildFilter ---

func TestBuildFilter_EmptyFiltersReturnsNil(t *testing.T) {
	result := buildFilter(map[string]string{})
	if result != nil {
		t.Errorf("expected nil for empty filters, got %v", result)
	}
}

func TestBuildFilter_NonEmptyFiltersReturnsMap(t *testing.T) {
	result := buildFilter(map[string]string{"service": "payment"})
	if result == nil {
		t.Error("expected non-nil filter for non-empty input")
	}
}

// --- SearchResult struct ---

func TestSearchResult_Fields(t *testing.T) {
	r := SearchResult{
		ID:      "result-1",
		Score:   0.92,
		Payload: map[string]interface{}{"cluster_id": "abc"},
	}
	if r.ID != "result-1" {
		t.Errorf("unexpected ID: %q", r.ID)
	}
	if r.Score != 0.92 {
		t.Errorf("unexpected score: %f", r.Score)
	}
	if r.Payload["cluster_id"] != "abc" {
		t.Errorf("unexpected payload: %v", r.Payload)
	}
}
