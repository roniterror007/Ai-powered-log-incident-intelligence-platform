package health

import (
	"context"
	"sync"
	"time"
)

// Checker provides a unified health endpoint for all dependencies.
// The system degrades gracefully: if AI services are down, logs still flow.
type Checker struct {
	mu     sync.RWMutex
	checks map[string]Check
}

type Check struct {
	Name    string `json:"name"`
	Status  string `json:"status"` // healthy, degraded, unhealthy
	Latency string `json:"latency,omitempty"`
	Error   string `json:"error,omitempty"`
}

type HealthReport struct {
	Status    string           `json:"status"`
	Checks   map[string]Check `json:"checks"`
	Timestamp time.Time        `json:"timestamp"`
}

type Pingable interface {
	Ping(ctx context.Context) error
}

func NewChecker() *Checker {
	return &Checker{
		checks: make(map[string]Check),
	}
}

// RunChecks pings all registered dependencies and returns a report.
func (h *Checker) RunChecks(ctx context.Context, deps map[string]Pingable) HealthReport {
	h.mu.Lock()
	defer h.mu.Unlock()

	var wg sync.WaitGroup
	results := make(chan Check, len(deps))

	for name, dep := range deps {
		wg.Add(1)
		go func(n string, d Pingable) {
			defer wg.Done()
			start := time.Now()
			err := d.Ping(ctx)
			latency := time.Since(start)

			c := Check{
				Name:    n,
				Latency: latency.String(),
			}
			if err != nil {
				c.Status = "unhealthy"
				c.Error = err.Error()
			} else {
				c.Status = "healthy"
			}
			results <- c
		}(name, dep)
	}

	wg.Wait()
	close(results)

	overallStatus := "healthy"
	for c := range results {
		h.checks[c.Name] = c
		// AI services being down = degraded, not unhealthy
		if c.Status == "unhealthy" {
			if c.Name == "embedding" || c.Name == "anomaly" {
				if overallStatus != "unhealthy" {
					overallStatus = "degraded"
				}
			} else {
				overallStatus = "unhealthy"
			}
		}
	}

	return HealthReport{
		Status:    overallStatus,
		Checks:   h.checks,
		Timestamp: time.Now().UTC(),
	}
}
