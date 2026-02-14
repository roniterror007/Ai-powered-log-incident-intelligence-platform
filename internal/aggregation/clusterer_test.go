package aggregation

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/ronit/log-intel/internal/models"
	"github.com/ronit/log-intel/internal/vectordb"
)

func newTestClusterer(t *testing.T, cfg ClustererConfig) *Clusterer {
	t.Helper()
	logger, err := zap.NewDevelopment()
	if err != nil {
		t.Fatalf("failed to create logger: %v", err)
	}
	vs, err := vectordb.NewVectorStore("localhost", 6334, 384, "test", logger)
	if err != nil {
		t.Fatalf("failed to create vector store: %v", err)
	}
	return NewClusterer(vs, cfg, logger)
}

func makeErrorLog(id, service, message string, ts time.Time) models.EnrichedLog {
	return models.EnrichedLog{
		NormalizedLog: models.NormalizedLog{
			ID:                id,
			Timestamp:         ts,
			Service:           service,
			Severity:          models.SeverityError,
			NormalizedMessage: message,
		},
	}
}

func makeCriticalLog(id, service, message string, ts time.Time) models.EnrichedLog {
	return models.EnrichedLog{
		NormalizedLog: models.NormalizedLog{
			ID:                id,
			Timestamp:         ts,
			Service:           service,
			Severity:          models.SeverityCritical,
			NormalizedMessage: message,
		},
	}
}

// seedIncident directly inserts an incident into activeIncidents for testing
// merge/expiry behavior without depending on vector DB or fallback matching.
func seedIncident(c *Clusterer, clusterID string, inc *models.Incident) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.activeIncidents[clusterID] = inc
}

// --- Test: Only error/critical logs get clustered ---

func TestClusterLogs_IgnoresNonErrorLogs(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	logs := []models.EnrichedLog{
		{NormalizedLog: models.NormalizedLog{
			ID: "1", Timestamp: now, Service: "api", Severity: models.SeverityInfo,
			NormalizedMessage: "request completed",
		}},
		{NormalizedLog: models.NormalizedLog{
			ID: "2", Timestamp: now, Service: "api", Severity: models.SeverityDebug,
			NormalizedMessage: "debug trace",
		}},
		{NormalizedLog: models.NormalizedLog{
			ID: "3", Timestamp: now, Service: "api", Severity: models.SeverityWarning,
			NormalizedMessage: "deprecated API used",
		}},
	}

	incidents := c.ClusterLogs(context.Background(), logs)
	if len(incidents) != 0 {
		t.Errorf("expected 0 incidents for non-error logs, got %d", len(incidents))
	}
}

func TestClusterLogs_ClustersErrorAndCritical(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	logs := []models.EnrichedLog{
		makeErrorLog("1", "payment", "connection refused to database host", now),
		makeCriticalLog("2", "auth", "authentication service unavailable for all users", now),
	}

	incidents := c.ClusterLogs(context.Background(), logs)
	if len(incidents) != 2 {
		t.Errorf("expected 2 incidents, got %d", len(incidents))
	}
}

// --- Test: New incident creation ---

func TestClusterLogs_CreatesNewIncident(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	logs := []models.EnrichedLog{
		makeErrorLog("log-1", "orders", "database connection timeout on primary host", now),
	}

	incidents := c.ClusterLogs(context.Background(), logs)
	if len(incidents) != 1 {
		t.Fatalf("expected 1 incident, got %d", len(incidents))
	}

	inc := incidents[0]
	if inc.Status != "open" {
		t.Errorf("expected status 'open', got %q", inc.Status)
	}
	if inc.LogCount != 1 {
		t.Errorf("expected log count 1, got %d", inc.LogCount)
	}
	if len(inc.Services) != 1 || inc.Services[0] != "orders" {
		t.Errorf("expected services [orders], got %v", inc.Services)
	}
	if inc.Severity != models.SeverityError {
		t.Errorf("expected severity error, got %s", inc.Severity)
	}
	if len(inc.SampleLogIDs) != 1 || inc.SampleLogIDs[0] != "log-1" {
		t.Errorf("expected sample log IDs [log-1], got %v", inc.SampleLogIDs)
	}
}

// --- Test: Fallback clustering groups by message prefix ---
// Note: fallbackCluster compares summary[:20] with msg[:20].
// Since summary format is "[service] message", the msg must start
// with "[service] " to match. We test this with matching prefixes.

func TestFallbackCluster_GroupsBySimilarMessage(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	// First log from "api" creates incident with summary "[api] connection refused..."
	log1 := makeErrorLog("1", "api", "connection refused to database host primary-db-01", now)
	c.ClusterLogs(context.Background(), []models.EnrichedLog{log1})

	// Second log with NormalizedMessage that starts with "[api] connection..."
	// This matches the summary prefix, so fallback clustering merges them
	log2 := makeErrorLog("2", "api",
		"[api] connection refused to database host replica-db-02",
		now.Add(1*time.Minute))
	incidents := c.ClusterLogs(context.Background(), []models.EnrichedLog{log2})

	if len(incidents) != 1 {
		t.Fatalf("expected 1 incident (merged via fallback), got %d", len(incidents))
	}
	if incidents[0].LogCount != 2 {
		t.Errorf("expected log count 2 after merge, got %d", incidents[0].LogCount)
	}
}

func TestFallbackCluster_NoMatchForDifferentMessages(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	log1 := makeErrorLog("1", "payment", "connection refused to database host primary-db", now)
	c.ClusterLogs(context.Background(), []models.EnrichedLog{log1})

	// Completely different message should not match
	log2 := makeErrorLog("2", "auth", "authentication token expired for user session", now.Add(1*time.Minute))
	c.ClusterLogs(context.Background(), []models.EnrichedLog{log2})

	active := c.GetActiveIncidents()
	if len(active) != 2 {
		t.Errorf("expected 2 separate incidents, got %d", len(active))
	}
}

// --- Test: Incident expiration uses maxIncidentAge config ---

func TestExpireIncidents_UsesConfiguredMaxAge(t *testing.T) {
	cfg := ClustererConfig{
		SimilarityThreshold: 0.75,
		TimeWindow:          15 * time.Minute,
		MaxIncidentAge:      30 * time.Minute,
	}
	c := newTestClusterer(t, cfg)

	// Directly seed an old incident (31 min ago)
	oldTime := time.Now().Add(-31 * time.Minute)
	seedIncident(c, "old-cluster", &models.Incident{
		ID:           "old-inc",
		Summary:      "old error",
		Services:     []string{"api"},
		Severity:     models.SeverityError,
		FirstSeen:    oldTime,
		LastSeen:     oldTime,
		LogCount:     1,
		SampleLogIDs: []string{"old-log"},
		Status:       "open",
		ClusterID:    "old-cluster",
	})

	if len(c.GetActiveIncidents()) != 1 {
		t.Fatal("expected 1 active incident before expiration")
	}

	// Process a new log — this triggers expireIncidents()
	newLog := makeErrorLog("2", "api", "brand new completely different error message here", time.Now())
	c.ClusterLogs(context.Background(), []models.EnrichedLog{newLog})

	active := c.GetActiveIncidents()
	// Old incident should be expired, only new one remains
	if len(active) != 1 {
		t.Errorf("expected 1 active incident after expiration, got %d", len(active))
	}
	for _, inc := range active {
		if inc.ID == "old-inc" {
			t.Error("old incident should have been expired but is still active")
		}
	}
}

func TestExpireIncidents_KeepsRecentIncidents(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig()) // 2h max age

	// Seed an incident 1 hour ago (within 2h window)
	recentTime := time.Now().Add(-1 * time.Hour)
	seedIncident(c, "recent-cluster", &models.Incident{
		ID:           "recent-inc",
		Summary:      "recent error",
		Services:     []string{"api"},
		Severity:     models.SeverityError,
		FirstSeen:    recentTime,
		LastSeen:     recentTime,
		LogCount:     1,
		SampleLogIDs: []string{"recent-log"},
		Status:       "open",
		ClusterID:    "recent-cluster",
	})

	// Trigger expiration via new log
	newLog := makeErrorLog("2", "api", "another completely different error message text", time.Now())
	c.ClusterLogs(context.Background(), []models.EnrichedLog{newLog})

	active := c.GetActiveIncidents()
	if len(active) != 2 {
		t.Errorf("expected 2 active incidents (both recent), got %d", len(active))
	}
}

// --- Test: Time window prevents merging stale incidents ---

func TestTimeWindow_RejectsOldIncidentMerge(t *testing.T) {
	cfg := ClustererConfig{
		SimilarityThreshold: 0.75,
		TimeWindow:          15 * time.Minute,
		MaxIncidentAge:      2 * time.Hour,
	}
	c := newTestClusterer(t, cfg)

	// Seed an incident from 30 min ago
	t0 := time.Now().Add(-30 * time.Minute)
	seedIncident(c, "stale-cluster", &models.Incident{
		ID:           "stale-inc",
		Summary:      "[payment] connection refused to database host primary-db-01",
		Services:     []string{"payment"},
		Severity:     models.SeverityError,
		FirstSeen:    t0,
		LastSeen:     t0,
		LogCount:     1,
		SampleLogIDs: []string{"old-log"},
		Status:       "open",
		ClusterID:    "stale-cluster",
	})

	// New log whose fallback matches the seeded incident's summary prefix,
	// but is 30 min later (beyond 15 min time window)
	t1 := time.Now()
	log2 := makeErrorLog("2", "payment",
		"[payment] connection refused to database host primary-db-01",
		t1)
	c.ClusterLogs(context.Background(), []models.EnrichedLog{log2})

	active := c.GetActiveIncidents()
	if len(active) != 2 {
		t.Errorf("expected 2 incidents (time window exceeded), got %d", len(active))
	}
}

func TestTimeWindow_AllowsMergeWithinWindow(t *testing.T) {
	cfg := ClustererConfig{
		SimilarityThreshold: 0.75,
		TimeWindow:          15 * time.Minute,
		MaxIncidentAge:      2 * time.Hour,
	}
	c := newTestClusterer(t, cfg)

	now := time.Now()
	// Seed an incident from "now"
	seedIncident(c, "recent-cluster", &models.Incident{
		ID:           "recent-inc",
		Summary:      "[payment] connection refused to database host primary-db-01",
		Services:     []string{"payment"},
		Severity:     models.SeverityError,
		FirstSeen:    now,
		LastSeen:     now,
		LogCount:     1,
		SampleLogIDs: []string{"first-log"},
		Status:       "open",
		ClusterID:    "recent-cluster",
	})

	// Log 5 min later — within 15 min window, matching prefix
	log2 := makeErrorLog("2", "orders",
		"[payment] connection refused to database host replica-db-02",
		now.Add(5*time.Minute))
	incidents := c.ClusterLogs(context.Background(), []models.EnrichedLog{log2})

	if len(incidents) != 1 {
		t.Fatalf("expected 1 merged incident, got %d", len(incidents))
	}
	if incidents[0].LogCount != 2 {
		t.Errorf("expected log count 2, got %d", incidents[0].LogCount)
	}
}

// --- Test: Severity escalation ---

func TestSeverityEscalation(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	// Seed an error-level incident
	seedIncident(c, "esc-cluster", &models.Incident{
		ID:           "esc-inc",
		Summary:      "[api] database connection pool exhausted on primary",
		Services:     []string{"api"},
		Severity:     models.SeverityError,
		FirstSeen:    now,
		LastSeen:     now,
		LogCount:     1,
		SampleLogIDs: []string{"first"},
		Status:       "open",
		ClusterID:    "esc-cluster",
	})

	// Send a critical log that matches the incident's summary prefix
	log2 := makeCriticalLog("2", "api",
		"[api] database connection pool exhausted on primary",
		now.Add(1*time.Minute))
	incidents := c.ClusterLogs(context.Background(), []models.EnrichedLog{log2})

	if len(incidents) != 1 {
		t.Fatalf("expected 1 incident, got %d", len(incidents))
	}
	if incidents[0].Severity != models.SeverityCritical {
		t.Errorf("expected severity to escalate to critical, got %s", incidents[0].Severity)
	}
}

// --- Test: Cross-service incident grouping ---

func TestCrossServiceGrouping(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	// Seed an incident from "payment"
	seedIncident(c, "cross-cluster", &models.Incident{
		ID:           "cross-inc",
		Summary:      "[payment] connection refused to database host primary-db-01",
		Services:     []string{"payment"},
		Severity:     models.SeverityError,
		FirstSeen:    now,
		LastSeen:     now,
		LogCount:     1,
		SampleLogIDs: []string{"first"},
		Status:       "open",
		ClusterID:    "cross-cluster",
	})

	// Different service, message matches summary prefix
	log2 := makeErrorLog("2", "orders",
		"[payment] connection refused to database host primary-db-01",
		now.Add(1*time.Minute))
	incidents := c.ClusterLogs(context.Background(), []models.EnrichedLog{log2})

	if len(incidents) != 1 {
		t.Fatalf("expected 1 merged incident, got %d", len(incidents))
	}
	services := incidents[0].Services
	if len(services) != 2 {
		t.Errorf("expected 2 services, got %v", services)
	}
}

// --- Test: Sample log IDs capped at 10 ---

func TestSampleLogIDsCappedAt10(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	// Seed an incident to merge into
	summary := "[api] connection refused to database host primary-db-01"
	seedIncident(c, "cap-cluster", &models.Incident{
		ID:           "cap-inc",
		Summary:      summary,
		Services:     []string{"api"},
		Severity:     models.SeverityError,
		FirstSeen:    now,
		LastSeen:     now,
		LogCount:     1,
		SampleLogIDs: []string{"seed-log"},
		Status:       "open",
		ClusterID:    "cap-cluster",
	})

	// Send 14 more logs that match the summary prefix
	for i := 0; i < 14; i++ {
		log := makeErrorLog(
			fmt.Sprintf("log-%d", i),
			"api",
			summary, // matches summary[:20]
			now.Add(time.Duration(i+1)*time.Second),
		)
		c.ClusterLogs(context.Background(), []models.EnrichedLog{log})
	}

	active := c.GetActiveIncidents()
	if len(active) != 1 {
		t.Fatalf("expected 1 incident, got %d", len(active))
	}
	if active[0].LogCount != 15 {
		t.Errorf("expected log count 15, got %d", active[0].LogCount)
	}
	if len(active[0].SampleLogIDs) > 10 {
		t.Errorf("expected at most 10 sample log IDs, got %d", len(active[0].SampleLogIDs))
	}
}

// --- Test: GetActiveIncidents returns copies ---

func TestGetActiveIncidents_ReturnsCopies(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()

	log1 := makeErrorLog("1", "api", "database connection timeout on primary host", now)
	c.ClusterLogs(context.Background(), []models.EnrichedLog{log1})

	incidents := c.GetActiveIncidents()
	if len(incidents) != 1 {
		t.Fatal("expected 1 incident")
	}

	// Mutating the returned copy should not affect internal state
	incidents[0].Status = "resolved"
	incidents[0].LogCount = 999

	fresh := c.GetActiveIncidents()
	if fresh[0].Status != "open" {
		t.Error("internal incident state was mutated through returned copy")
	}
	if fresh[0].LogCount != 1 {
		t.Error("internal log count was mutated through returned copy")
	}
}

// --- Test: Generate summary ---

func TestGenerateSummary(t *testing.T) {
	log := models.EnrichedLog{
		NormalizedLog: models.NormalizedLog{
			Service:           "payment",
			NormalizedMessage: "connection refused",
		},
	}
	summary := generateSummary(log)
	expected := "[payment] connection refused"
	if summary != expected {
		t.Errorf("expected %q, got %q", expected, summary)
	}
}

func TestGenerateSummary_TruncatesLongMessages(t *testing.T) {
	longMsg := ""
	for i := 0; i < 200; i++ {
		longMsg += "x"
	}
	log := models.EnrichedLog{
		NormalizedLog: models.NormalizedLog{
			Service:           "api",
			NormalizedMessage: longMsg,
		},
	}
	summary := generateSummary(log)
	// "[api] " = 6 chars + 120 chars = 126 max
	if len(summary) > 126 {
		t.Errorf("summary too long: %d chars", len(summary))
	}
}

// --- Test: escalateSeverity ---

func TestEscalateSeverity(t *testing.T) {
	tests := []struct {
		current  models.Severity
		incoming models.Severity
		expected models.Severity
	}{
		{models.SeverityError, models.SeverityCritical, models.SeverityCritical},
		{models.SeverityCritical, models.SeverityError, models.SeverityCritical},
		{models.SeverityWarning, models.SeverityError, models.SeverityError},
		{models.SeverityError, models.SeverityError, models.SeverityError},
	}

	for _, tt := range tests {
		result := escalateSeverity(tt.current, tt.incoming)
		if result != tt.expected {
			t.Errorf("escalateSeverity(%s, %s) = %s, want %s",
				tt.current, tt.incoming, result, tt.expected)
		}
	}
}

// --- Test: containsPrefix ---

func TestContainsPrefix(t *testing.T) {
	tests := []struct {
		summary  string
		msg      string
		expected bool
	}{
		{"[api] connection refused to db", "connection refused to db host", false}, // summary starts with "[api] "
		{"connection refused to database host primary", "connection refused to database host replica", true},
		{"short", "short msg", false}, // msg < 20 chars
		{"", "something longer than twenty characters", false},
	}

	for _, tt := range tests {
		result := containsPrefix(tt.summary, tt.msg)
		if result != tt.expected {
			t.Errorf("containsPrefix(%q, %q) = %v, want %v",
				tt.summary, tt.msg, result, tt.expected)
		}
	}
}

// --- Test: containsString ---

func TestContainsString(t *testing.T) {
	if !containsString([]string{"a", "b", "c"}, "b") {
		t.Error("expected true for existing element")
	}
	if containsString([]string{"a", "b", "c"}, "d") {
		t.Error("expected false for missing element")
	}
	if containsString([]string{}, "a") {
		t.Error("expected false for empty slice")
	}
}

// --- Test: Concurrent access safety (data race detector) ---

func TestConcurrentAccess_NoDataRace(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	now := time.Now()
	ctx := context.Background()

	var wg sync.WaitGroup

	// Concurrent writers
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			log := makeErrorLog(
				fmt.Sprintf("concurrent-%d", i),
				"svc",
				"connection refused to database host primary-db-instance",
				now.Add(time.Duration(i)*time.Second),
			)
			c.ClusterLogs(ctx, []models.EnrichedLog{log})
		}(i)
	}

	// Concurrent readers
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.GetActiveIncidents()
		}()
	}

	wg.Wait()

	// Just verify no panic/race — count doesn't matter
	active := c.GetActiveIncidents()
	if len(active) == 0 {
		t.Error("expected at least 1 incident from concurrent writes")
	}
}

// --- Test: Empty batch ---

func TestClusterLogs_EmptyBatch(t *testing.T) {
	c := newTestClusterer(t, DefaultClustererConfig())
	incidents := c.ClusterLogs(context.Background(), []models.EnrichedLog{})
	if incidents != nil {
		t.Errorf("expected nil for empty batch, got %v", incidents)
	}
}

// --- Test: DefaultClustererConfig values ---

func TestDefaultClustererConfig(t *testing.T) {
	cfg := DefaultClustererConfig()
	if cfg.SimilarityThreshold != 0.75 {
		t.Errorf("expected threshold 0.75, got %f", cfg.SimilarityThreshold)
	}
	if cfg.TimeWindow != 15*time.Minute {
		t.Errorf("expected time window 15m, got %v", cfg.TimeWindow)
	}
	if cfg.MaxIncidentAge != 2*time.Hour {
		t.Errorf("expected max incident age 2h, got %v", cfg.MaxIncidentAge)
	}
}
