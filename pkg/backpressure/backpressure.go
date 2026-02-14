package backpressure

import (
	"sync/atomic"
	"time"
)

// Controller implements adaptive backpressure based on pending message count.
// When the system is overwhelmed, it signals callers to slow down rather than
// dropping messages — satisfying the "never drop logs" invariant.
type Controller struct {
	pending    atomic.Int64
	maxPending int64
	cooldown   time.Duration
}

type Status struct {
	Pending     int64   `json:"pending"`
	MaxPending  int64   `json:"max_pending"`
	Utilization float64 `json:"utilization"`
	ShouldBlock bool    `json:"should_block"`
}

func New(maxPending int, cooldown time.Duration) *Controller {
	return &Controller{
		maxPending: int64(maxPending),
		cooldown:   cooldown,
	}
}

// Acquire attempts to reserve capacity for n messages.
// Returns false if the system is at capacity — the caller must retry.
func (c *Controller) Acquire(n int) bool {
	current := c.pending.Load()
	if current+int64(n) > c.maxPending {
		return false
	}
	c.pending.Add(int64(n))
	return true
}

// Release frees capacity after messages have been committed to Kafka.
func (c *Controller) Release(n int) {
	c.pending.Add(-int64(n))
}

// Status returns current pressure metrics for health checks and monitoring.
func (c *Controller) Status() Status {
	current := c.pending.Load()
	utilization := float64(current) / float64(c.maxPending)
	return Status{
		Pending:     current,
		MaxPending:  c.maxPending,
		Utilization: utilization,
		ShouldBlock: utilization > 0.9,
	}
}

// WaitIfNeeded blocks the caller when utilization exceeds 90%.
// This creates natural backpressure on HTTP clients via increased latency.
func (c *Controller) WaitIfNeeded() {
	status := c.Status()
	if status.ShouldBlock {
		time.Sleep(c.cooldown)
	}
}
