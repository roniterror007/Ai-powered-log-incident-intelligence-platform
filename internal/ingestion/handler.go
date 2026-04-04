package ingestion

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/internal/kafka"
	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/internal/normalization"
	"github.com/ronit/log-intel/internal/search"
	"github.com/ronit/log-intel/pkg/backpressure"
)

// Handler accepts log ingestion via HTTP and OTEL, then publishes to Kafka.
// Design decisions:
//   - Logs get an ID assigned at ingestion so they're traceable end-to-end
//   - Backpressure is applied before Kafka publish to protect the broker
//   - The handler returns 202 Accepted (async) — not 200 OK — because
//     downstream processing (normalization, AI) happens asynchronously
//   - On backpressure, returns 429 with Retry-After header
type Handler struct {
	producer      *kafka.Producer
	backpressure  *backpressure.Controller
	rawTopic      string
	enrichedTopic string
	maxBatch      int
	normalizer    *normalization.Normalizer
	searchClient  *search.Client
	logger        *zap.Logger
}

func NewHandler(producer *kafka.Producer, bp *backpressure.Controller, rawTopic, enrichedTopic string, maxBatch int, searchClient *search.Client, logger *zap.Logger) *Handler {
	return &Handler{
		producer:      producer,
		backpressure:  bp,
		rawTopic:      rawTopic,
		enrichedTopic: enrichedTopic,
		maxBatch:      maxBatch,
		normalizer:    normalization.New(),
		searchClient:  searchClient,
		logger:        logger,
	}
}

// IngestLogs handles POST /api/v1/logs
// Accepts a batch of logs, validates, assigns IDs, publishes to Kafka.
func (h *Handler) IngestLogs(c *gin.Context) {
	var req models.IngestRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body", "details": err.Error()})
		return
	}

	if len(req.Logs) > h.maxBatch {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{
			"error":     "batch too large",
			"max_batch": h.maxBatch,
		})
		return
	}

	// Check backpressure before accepting work
	if !h.backpressure.Acquire(len(req.Logs)) {
		status := h.backpressure.Status()
		c.Header("Retry-After", "5")
		c.JSON(http.StatusTooManyRequests, gin.H{
			"error":       "system under pressure",
			"utilization": status.Utilization,
			"retry_after": 5,
		})
		return
	}

	accepted := 0
	for i := range req.Logs {
		log := &req.Logs[i]

		// Assign ID if not provided
		if log.ID == "" {
			log.ID = uuid.New().String()
		}
		if log.Timestamp.IsZero() {
			log.Timestamp = time.Now().UTC()
		}
		if log.Severity == "" {
			log.Severity = models.SeverityInfo
		} else {
			log.Severity = models.Severity(strings.ToLower(string(log.Severity)))
		}

		// Publish to Kafka — use service name as key for partition affinity
		if err := h.producer.PublishJSON(c.Request.Context(), h.rawTopic, log.Service, log); err != nil {
			h.logger.Error("failed to publish log",
				zap.String("log_id", log.ID),
				zap.Error(err),
			)
			h.backpressure.Release(1)
			continue
		}

		// Local pipeline fallback: publish normalized payload directly to enriched topic.
		normalized := h.normalizer.NormalizeLog(*log)
		if err := h.producer.PublishJSON(c.Request.Context(), h.enrichedTopic, normalized.Service, &normalized); err != nil {
			h.logger.Error("failed to publish enriched log",
				zap.String("log_id", log.ID),
				zap.Error(err),
			)
		}

		if h.searchClient != nil {
			enriched := models.EnrichedLog{NormalizedLog: normalized}
			if err := h.searchClient.IndexLog(c.Request.Context(), enriched); err != nil {
				h.logger.Warn("failed to index log in opensearch",
					zap.String("log_id", log.ID),
					zap.Error(err),
				)
			}
		}
		accepted++
	}

	h.logger.Info("ingested batch",
		zap.Int("accepted", accepted),
		zap.Int("total", len(req.Logs)),
	)

	c.JSON(http.StatusAccepted, models.IngestResponse{
		Accepted: accepted,
		Status:   "queued",
	})
}

// IngestSingle handles POST /api/v1/log (single log convenience endpoint)
func (h *Handler) IngestSingle(c *gin.Context) {
	var log models.RawLog
	if err := c.ShouldBindJSON(&log); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log entry"})
		return
	}

	if log.ID == "" {
		log.ID = uuid.New().String()
	}
	if log.Timestamp.IsZero() {
		log.Timestamp = time.Now().UTC()
	}
	if log.Severity == "" {
		log.Severity = models.SeverityInfo
	} else {
		log.Severity = models.Severity(strings.ToLower(string(log.Severity)))
	}

	if !h.backpressure.Acquire(1) {
		c.Header("Retry-After", "5")
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "system under pressure"})
		return
	}

	if err := h.producer.PublishJSON(c.Request.Context(), h.rawTopic, log.Service, &log); err != nil {
		h.backpressure.Release(1)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to queue log"})
		return
	}

	normalized := h.normalizer.NormalizeLog(log)
	if err := h.producer.PublishJSON(c.Request.Context(), h.enrichedTopic, normalized.Service, &normalized); err != nil {
		h.logger.Error("failed to publish enriched log",
			zap.String("log_id", log.ID),
			zap.Error(err),
		)
	}

	if h.searchClient != nil {
		enriched := models.EnrichedLog{NormalizedLog: normalized}
		if err := h.searchClient.IndexLog(c.Request.Context(), enriched); err != nil {
			h.logger.Warn("failed to index log in opensearch",
				zap.String("log_id", log.ID),
				zap.Error(err),
			)
		}
	}

	c.JSON(http.StatusAccepted, models.IngestResponse{Accepted: 1, Status: "queued"})
}

// BackpressureStatus returns current system pressure for monitoring.
func (h *Handler) BackpressureStatus(c *gin.Context) {
	c.JSON(http.StatusOK, h.backpressure.Status())
}
