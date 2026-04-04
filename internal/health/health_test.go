package health

import (
	"context"
	"errors"
	"testing"
	"time"
)

// mockPingable is a test double for any Pingable dependency.
type mockPingable struct {
	err     error
	latency time.Duration
}

func (m *mockPingable) Ping(ctx context.Context) error {
	if m.latency > 0 {
		time.Sleep(m.latency)
	}
	return m.err
}

// --- NewChecker ---

func TestNewChecker_ReturnsNonNil(t *testing.T) {
	c := NewChecker()
	if c == nil {
		t.Fatal("expected non-nil checker")
	}
}

// --- RunChecks: all healthy ---

func TestRunChecks_AllHealthy(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"opensearch": &mockPingable{},
		"redis":      &mockPingable{},
		"qdrant":     &mockPingable{},
	}

	report := c.RunChecks(context.Background(), deps)
	if report.Status != "healthy" {
		t.Errorf("expected status=healthy, got %q", report.Status)
	}
	for name, check := range report.Checks {
		if check.Status != "healthy" {
			t.Errorf("check %q: expected healthy, got %q", name, check.Status)
		}
	}
}

// --- RunChecks: critical dependency unhealthy ---

func TestRunChecks_CriticalDepUnhealthy_StatusUnhealthy(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"opensearch": &mockPingable{err: errors.New("connection refused")},
		"redis":      &mockPingable{},
	}

	report := c.RunChecks(context.Background(), deps)
	if report.Status != "unhealthy" {
		t.Errorf("expected unhealthy when core dep fails, got %q", report.Status)
	}
}

// --- RunChecks: AI service unhealthy → degraded ---

func TestRunChecks_EmbeddingDown_StatusDegraded(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"opensearch": &mockPingable{},
		"embedding":  &mockPingable{err: errors.New("model not loaded")},
	}

	report := c.RunChecks(context.Background(), deps)
	if report.Status != "degraded" {
		t.Errorf("expected degraded when embedding fails, got %q", report.Status)
	}
}

func TestRunChecks_AnomalyDown_StatusDegraded(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"opensearch": &mockPingable{},
		"anomaly":    &mockPingable{err: errors.New("model unavailable")},
	}

	report := c.RunChecks(context.Background(), deps)
	if report.Status != "degraded" {
		t.Errorf("expected degraded when anomaly fails, got %q", report.Status)
	}
}

// --- RunChecks: error details captured ---

func TestRunChecks_ErrorMessageCaptured(t *testing.T) {
	c := NewChecker()
	wantErr := "timeout connecting to opensearch"
	deps := map[string]Pingable{
		"opensearch": &mockPingable{err: errors.New(wantErr)},
	}

	report := c.RunChecks(context.Background(), deps)
	check, ok := report.Checks["opensearch"]
	if !ok {
		t.Fatal("expected opensearch check in report")
	}
	if check.Error != wantErr {
		t.Errorf("expected error %q, got %q", wantErr, check.Error)
	}
}

// --- RunChecks: latency captured ---

func TestRunChecks_LatencyCaptured(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"redis": &mockPingable{latency: 5 * time.Millisecond},
	}

	report := c.RunChecks(context.Background(), deps)
	check, ok := report.Checks["redis"]
	if !ok {
		t.Fatal("expected redis check in report")
	}
	if check.Latency == "" {
		t.Error("expected non-empty latency string")
	}
}

// --- RunChecks: empty deps ---

func TestRunChecks_EmptyDeps_ReturnsHealthy(t *testing.T) {
	c := NewChecker()
	report := c.RunChecks(context.Background(), map[string]Pingable{})
	if report.Status != "healthy" {
		t.Errorf("expected healthy with no deps, got %q", report.Status)
	}
}

// --- RunChecks: timestamp set ---

func TestRunChecks_TimestampSet(t *testing.T) {
	c := NewChecker()
	before := time.Now().Add(-time.Second)
	report := c.RunChecks(context.Background(), map[string]Pingable{})
	if report.Timestamp.Before(before) {
		t.Errorf("expected recent timestamp, got %v", report.Timestamp)
	}
}

// --- RunChecks: all check names present ---

func TestRunChecks_AllChecksPresent(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"opensearch": &mockPingable{},
		"qdrant":     &mockPingable{},
		"redis":      &mockPingable{},
	}

	report := c.RunChecks(context.Background(), deps)
	for name := range deps {
		if _, ok := report.Checks[name]; !ok {
			t.Errorf("expected check %q in report, but not found", name)
		}
	}
}

// --- RunChecks: concurrent-safe ---

func TestRunChecks_ConcurrentDepsRunInParallel(t *testing.T) {
	c := NewChecker()
	// Each dep takes 20ms; with 5 deps in parallel total should be ~20ms, not 100ms
	deps := map[string]Pingable{
		"dep1": &mockPingable{latency: 20 * time.Millisecond},
		"dep2": &mockPingable{latency: 20 * time.Millisecond},
		"dep3": &mockPingable{latency: 20 * time.Millisecond},
		"dep4": &mockPingable{latency: 20 * time.Millisecond},
		"dep5": &mockPingable{latency: 20 * time.Millisecond},
	}

	start := time.Now()
	c.RunChecks(context.Background(), deps)
	elapsed := time.Since(start)

	// Should complete in well under 100ms if running in parallel
	if elapsed > 90*time.Millisecond {
		t.Errorf("expected parallel execution, but took %v (sequential would take ~100ms)", elapsed)
	}
}

// --- Check struct fields ---

func TestCheck_HealthyFields(t *testing.T) {
	c := NewChecker()
	deps := map[string]Pingable{
		"opensearch": &mockPingable{},
	}
	report := c.RunChecks(context.Background(), deps)
	check := report.Checks["opensearch"]
	if check.Name != "opensearch" {
		t.Errorf("expected name=opensearch, got %q", check.Name)
	}
	if check.Status != "healthy" {
		t.Errorf("expected status=healthy, got %q", check.Status)
	}
	if check.Error != "" {
		t.Errorf("expected no error for healthy check, got %q", check.Error)
	}
}
