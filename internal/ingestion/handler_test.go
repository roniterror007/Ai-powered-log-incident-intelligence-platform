package ingestion

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/internal/kafka"
	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/pkg/backpressure"
)

func init() {
	gin.SetMode(gin.TestMode)
}

// newTestHandler creates a Handler backed by a no-op Kafka producer.
func newTestHandler(t *testing.T, maxBatch int, bpMax int) (*Handler, *gin.Engine) {
	t.Helper()
	logger, _ := zap.NewDevelopment()
	producer, err := kafka.NewProducer(kafka.DefaultProducerConfig("localhost:9092"), logger)
	if err != nil {
		t.Fatalf("failed to create producer: %v", err)
	}
	bp := backpressure.New(bpMax, time.Millisecond)
	h := NewHandler(producer, bp, "logs.raw", maxBatch, logger)

	router := gin.New()
	router.POST("/api/v1/logs", h.IngestLogs)
	router.POST("/api/v1/log", h.IngestSingle)
	router.GET("/api/v1/pressure", h.BackpressureStatus)
	return h, router
}

func doRequest(router *gin.Engine, method, path string, body interface{}) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	if body != nil {
		json.NewEncoder(&buf).Encode(body) //nolint
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

// --- POST /api/v1/logs ---

func TestIngestLogs_ValidBatch_Returns202(t *testing.T) {
	_, router := newTestHandler(t, 100, 10000)

	reqBody := models.IngestRequest{
		Logs: []models.RawLog{
			{Service: "payment", Severity: models.SeverityError, Message: "connection refused", Timestamp: time.Now()},
			{Service: "orders", Severity: models.SeverityInfo, Message: "order created", Timestamp: time.Now()},
		},
	}
	w := doRequest(router, http.MethodPost, "/api/v1/logs", reqBody)
	if w.Code != http.StatusAccepted {
		t.Errorf("expected 202, got %d: %s", w.Code, w.Body.String())
	}

	var resp models.IngestResponse
	json.NewDecoder(w.Body).Decode(&resp) //nolint
	if resp.Accepted != 2 {
		t.Errorf("expected accepted=2, got %d", resp.Accepted)
	}
	if resp.Status != "queued" {
		t.Errorf("expected status=queued, got %q", resp.Status)
	}
}

func TestIngestLogs_InvalidJSON_Returns400(t *testing.T) {
	_, router := newTestHandler(t, 100, 10000)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/logs", bytes.NewBufferString(`{invalid json`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestIngestLogs_EmptyBatch_Returns400(t *testing.T) {
	_, router := newTestHandler(t, 100, 10000)

	// IngestRequest binding requires min=1, so empty logs should fail validation
	w := doRequest(router, http.MethodPost, "/api/v1/logs", map[string]interface{}{
		"logs": []interface{}{},
	})
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for empty logs, got %d", w.Code)
	}
}

func TestIngestLogs_ExceedsMaxBatch_Returns413(t *testing.T) {
	_, router := newTestHandler(t, 2, 10000)

	reqBody := models.IngestRequest{
		Logs: []models.RawLog{
			{Service: "svc", Severity: models.SeverityInfo, Message: "a", Timestamp: time.Now()},
			{Service: "svc", Severity: models.SeverityInfo, Message: "b", Timestamp: time.Now()},
			{Service: "svc", Severity: models.SeverityInfo, Message: "c", Timestamp: time.Now()},
		},
	}
	w := doRequest(router, http.MethodPost, "/api/v1/logs", reqBody)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("expected 413, got %d: %s", w.Code, w.Body.String())
	}
}

func TestIngestLogs_BackpressureActive_Returns429(t *testing.T) {
	_, router := newTestHandler(t, 100, 1) // max 1 pending

	// Fill up the backpressure buffer
	first := models.IngestRequest{
		Logs: []models.RawLog{
			{Service: "svc", Severity: models.SeverityInfo, Message: "msg", Timestamp: time.Now()},
		},
	}
	doRequest(router, http.MethodPost, "/api/v1/logs", first) //nolint — fills buffer

	// Second request should be rejected
	second := models.IngestRequest{
		Logs: []models.RawLog{
			{Service: "svc", Severity: models.SeverityInfo, Message: "msg2", Timestamp: time.Now()},
		},
	}
	w := doRequest(router, http.MethodPost, "/api/v1/logs", second)
	if w.Code != http.StatusTooManyRequests {
		t.Errorf("expected 429 under backpressure, got %d", w.Code)
	}
}

func TestIngestLogs_AssignsIDIfMissing(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	producer, _ := kafka.NewProducer(kafka.DefaultProducerConfig("localhost:9092"), logger)

	// Capture what was published
	var publishedKey string
	producer.SetSendFn(func(topic string, key, value []byte) error {
		publishedKey = string(key)
		return nil
	})

	bp := backpressure.New(10000, time.Millisecond)
	h := NewHandler(producer, bp, "logs.raw", 100, logger)

	router := gin.New()
	router.POST("/api/v1/logs", h.IngestLogs)

	reqBody := models.IngestRequest{
		Logs: []models.RawLog{
			{Service: "auth", Severity: models.SeverityError, Message: "failed", Timestamp: time.Now()},
			// No ID set
		},
	}
	doRequest(router, http.MethodPost, "/api/v1/logs", reqBody) //nolint
	if publishedKey != "auth" {
		t.Errorf("expected key=auth, got %q", publishedKey)
	}
}

// --- POST /api/v1/log (single) ---

func TestIngestSingle_ValidLog_Returns202(t *testing.T) {
	_, router := newTestHandler(t, 100, 10000)

	log := models.RawLog{
		Service:   "api",
		Severity:  models.SeverityWarning,
		Message:   "disk usage high",
		Timestamp: time.Now(),
	}
	w := doRequest(router, http.MethodPost, "/api/v1/log", log)
	if w.Code != http.StatusAccepted {
		t.Errorf("expected 202, got %d: %s", w.Code, w.Body.String())
	}

	var resp models.IngestResponse
	json.NewDecoder(w.Body).Decode(&resp) //nolint
	if resp.Accepted != 1 {
		t.Errorf("expected accepted=1, got %d", resp.Accepted)
	}
}

func TestIngestSingle_InvalidJSON_Returns400(t *testing.T) {
	_, router := newTestHandler(t, 100, 10000)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/log", bytes.NewBufferString(`bad json`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestIngestSingle_BackpressureActive_Returns429(t *testing.T) {
	_, router := newTestHandler(t, 100, 1) // 1 slot max

	log := models.RawLog{
		Service: "svc", Severity: models.SeverityInfo,
		Message: "msg", Timestamp: time.Now(),
	}
	doRequest(router, http.MethodPost, "/api/v1/log", log) //nolint fills slot
	w := doRequest(router, http.MethodPost, "/api/v1/log", log)
	if w.Code != http.StatusTooManyRequests {
		t.Errorf("expected 429 under backpressure, got %d", w.Code)
	}
}

// --- GET /api/v1/pressure ---

func TestBackpressureStatus_ReturnsJSON(t *testing.T) {
	_, router := newTestHandler(t, 100, 1000)
	w := doRequest(router, http.MethodGet, "/api/v1/pressure", nil)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var status backpressure.Status
	if err := json.NewDecoder(w.Body).Decode(&status); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if status.MaxPending != 1000 {
		t.Errorf("expected max_pending=1000, got %d", status.MaxPending)
	}
}

// --- Response body structure ---

func TestIngestSingle_KafkaFailure_Returns500(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	producer, _ := kafka.NewProducer(kafka.DefaultProducerConfig("localhost:9092"), logger)
	producer.SetSendFn(func(topic string, key, value []byte) error {
		return errors.New("kafka unavailable")
	})

	bp := backpressure.New(10000, time.Millisecond)
	h := NewHandler(producer, bp, "logs.raw", 100, logger)

	router := gin.New()
	router.POST("/api/v1/log", h.IngestSingle)

	log := models.RawLog{
		Service: "svc", Severity: models.SeverityError,
		Message: "msg", Timestamp: time.Now(),
	}
	w := doRequest(router, http.MethodPost, "/api/v1/log", log)
	if w.Code != http.StatusInternalServerError {
		t.Errorf("expected 500 on kafka failure, got %d: %s", w.Code, w.Body.String())
	}
}

func TestIngestLogs_ResponseBodyHasAcceptedAndStatus(t *testing.T) {
	_, router := newTestHandler(t, 100, 10000)
	reqBody := models.IngestRequest{
		Logs: []models.RawLog{
			{Service: "svc", Severity: models.SeverityInfo, Message: "msg", Timestamp: time.Now()},
		},
	}
	w := doRequest(router, http.MethodPost, "/api/v1/logs", reqBody)

	var resp map[string]interface{}
	json.NewDecoder(w.Body).Decode(&resp) //nolint
	if _, ok := resp["accepted"]; !ok {
		t.Error("response missing 'accepted' field")
	}
	if _, ok := resp["status"]; !ok {
		t.Error("response missing 'status' field")
	}
}
