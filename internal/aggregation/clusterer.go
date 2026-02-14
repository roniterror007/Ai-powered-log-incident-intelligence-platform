package aggregation

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/internal/vectordb"
	"github.com/ronit/log-intel/pkg/circuitbreaker"
)

// Clusterer groups semantically similar logs into incidents.
// Algorithm:
//  1. For each enriched log, search vector DB for similar logs (cosine > threshold)
//  2. If similar logs exist in an open incident, add this log to that incident
//  3. If no match, create a new incident
//  4. Incidents are correlated across services via time windows
//
// This replaces rule-based alerting with semantic grouping — a database timeout
// in the payment service and a connection refused in orders are grouped together
// because their embeddings are similar, not because someone wrote a regex.
type Clusterer struct {
	mu                sync.RWMutex
	activeIncidents   map[string]*models.Incident // clusterID → incident
	vectorStore       *vectordb.VectorStore
	vectorCB          *circuitbreaker.CircuitBreaker
	similarityThresh  float32
	timeWindow        time.Duration
	maxIncidentAge    time.Duration
	logger            *zap.Logger
}

type ClustererConfig struct {
	SimilarityThreshold float32       // Cosine similarity threshold (0.75 recommended)
	TimeWindow          time.Duration // Group logs within this window (15min default)
	MaxIncidentAge      time.Duration // Auto-close incidents older than this
}

func DefaultClustererConfig() ClustererConfig {
	return ClustererConfig{
		SimilarityThreshold: 0.75,
		TimeWindow:          15 * time.Minute,
		MaxIncidentAge:      2 * time.Hour,
	}
}

func NewClusterer(vs *vectordb.VectorStore, cfg ClustererConfig, logger *zap.Logger) *Clusterer {
	return &Clusterer{
		activeIncidents:  make(map[string]*models.Incident),
		vectorStore:      vs,
		vectorCB:         circuitbreaker.New(5, 3, 30*time.Second),
		similarityThresh: cfg.SimilarityThreshold,
		timeWindow:       cfg.TimeWindow,
		maxIncidentAge:   cfg.MaxIncidentAge,
		logger:           logger,
	}
}

// ClusterLogs processes a batch of enriched logs and returns updated/new incidents.
func (c *Clusterer) ClusterLogs(ctx context.Context, logs []models.EnrichedLog) []models.Incident {
	var updatedIncidents []models.Incident

	for _, log := range logs {
		incident := c.assignToIncident(ctx, log)
		if incident != nil {
			updatedIncidents = append(updatedIncidents, *incident)
		}
	}

	// Expire old incidents
	c.expireIncidents()

	return updatedIncidents
}

func (c *Clusterer) assignToIncident(ctx context.Context, log models.EnrichedLog) *models.Incident {
	// Only cluster error-level and above
	if log.Severity != models.SeverityError && log.Severity != models.SeverityCritical {
		return nil
	}

	// Try vector similarity search (with circuit breaker)
	var clusterID string
	err := c.vectorCB.Execute(func() error {
		if log.Embedding == nil {
			return fmt.Errorf("no embedding")
		}
		results, err := c.vectorStore.Search(ctx, log.Embedding, 5, map[string]string{})
		if err != nil {
			return err
		}

		// Find best matching existing incident
		for _, result := range results {
			if result.Score >= c.similarityThresh {
				if cid, ok := result.Payload["cluster_id"].(string); ok {
					clusterID = cid
					break
				}
			}
		}
		return nil
	})

	if err != nil {
		// Vector DB unavailable — fall back to normalized message matching
		clusterID = c.fallbackCluster(log)
		c.logger.Warn("vector search failed, using fallback clustering",
			zap.String("log_id", log.ID),
			zap.Error(err),
		)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if clusterID != "" {
		// Add to existing incident (only if within time window)
		if incident, exists := c.activeIncidents[clusterID]; exists && log.Timestamp.Sub(incident.LastSeen) <= c.timeWindow {
			incident.LogCount++
			incident.LastSeen = log.Timestamp
			if !containsString(incident.Services, log.Service) {
				incident.Services = append(incident.Services, log.Service)
			}
			if len(incident.SampleLogIDs) < 10 {
				incident.SampleLogIDs = append(incident.SampleLogIDs, log.ID)
			}
			incident.Severity = escalateSeverity(incident.Severity, log.Severity)
			return incident
		}
	}

	// Create new incident
	clusterID = uuid.New().String()
	incident := &models.Incident{
		ID:           uuid.New().String(),
		Summary:      generateSummary(log),
		Services:     []string{log.Service},
		Severity:     log.Severity,
		FirstSeen:    log.Timestamp,
		LastSeen:     log.Timestamp,
		LogCount:     1,
		SampleLogIDs: []string{log.ID},
		Status:       "open",
		ClusterID:    clusterID,
	}

	c.activeIncidents[clusterID] = incident
	c.logger.Info("new incident created",
		zap.String("incident_id", incident.ID),
		zap.String("summary", incident.Summary),
		zap.String("service", log.Service),
	)

	return incident
}

// fallbackCluster uses normalized message prefix as a cluster key
// when vector search is unavailable. Less accurate but ensures
// logs are always grouped.
func (c *Clusterer) fallbackCluster(log models.EnrichedLog) string {
	msg := log.NormalizedMessage
	if len(msg) > 80 {
		msg = msg[:80]
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	// Check existing incidents for message prefix match
	for cid, incident := range c.activeIncidents {
		if incident.Summary != "" && containsPrefix(incident.Summary, msg) {
			return cid
		}
	}
	return ""
}

func (c *Clusterer) expireIncidents() {
	c.mu.Lock()
	defer c.mu.Unlock()

	cutoff := time.Now().Add(-c.maxIncidentAge)
	for cid, incident := range c.activeIncidents {
		if incident.LastSeen.Before(cutoff) {
			incident.Status = "resolved"
			delete(c.activeIncidents, cid)
			c.logger.Info("incident expired",
				zap.String("incident_id", incident.ID),
				zap.Int("total_logs", incident.LogCount),
			)
		}
	}
}

// GetActiveIncidents returns all currently open incidents.
func (c *Clusterer) GetActiveIncidents() []models.Incident {
	c.mu.RLock()
	defer c.mu.RUnlock()

	incidents := make([]models.Incident, 0, len(c.activeIncidents))
	for _, inc := range c.activeIncidents {
		incidents = append(incidents, *inc)
	}
	return incidents
}

func generateSummary(log models.EnrichedLog) string {
	msg := log.NormalizedMessage
	if len(msg) > 120 {
		msg = msg[:120]
	}
	return fmt.Sprintf("[%s] %s", log.Service, msg)
}

func escalateSeverity(current, incoming models.Severity) models.Severity {
	rank := map[models.Severity]int{
		models.SeverityDebug:    0,
		models.SeverityInfo:     1,
		models.SeverityWarning:  2,
		models.SeverityError:    3,
		models.SeverityCritical: 4,
	}
	if rank[incoming] > rank[current] {
		return incoming
	}
	return current
}

func containsString(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

func containsPrefix(summary, msg string) bool {
	if len(msg) < 20 {
		return false
	}
	return len(summary) >= 20 && summary[:20] == msg[:20]
}
