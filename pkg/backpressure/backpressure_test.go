package backpressure

import (
	"sync"
	"testing"
	"time"
)

// --- Acquire / Release ---

func TestAcquire_SucceedsWithinCapacity(t *testing.T) {
	c := New(100, time.Millisecond)
	if !c.Acquire(50) {
		t.Error("expected Acquire(50) to succeed with max=100")
	}
}

func TestAcquire_FailsWhenCapacityExceeded(t *testing.T) {
	c := New(10, time.Millisecond)
	if !c.Acquire(10) {
		t.Fatal("expected first Acquire(10) to succeed")
	}
	if c.Acquire(1) {
		t.Error("expected Acquire(1) to fail when capacity full")
	}
}

func TestAcquire_FailsForOversizedBatch(t *testing.T) {
	c := New(5, time.Millisecond)
	if c.Acquire(10) {
		t.Error("expected Acquire(10) to fail when max=5")
	}
}

func TestRelease_FreesCapacity(t *testing.T) {
	c := New(10, time.Millisecond)
	c.Acquire(10)
	c.Release(5)
	if !c.Acquire(5) {
		t.Error("expected Acquire(5) to succeed after Release(5)")
	}
}

func TestRelease_AllowsReuse(t *testing.T) {
	c := New(10, time.Millisecond)
	for i := 0; i < 5; i++ {
		if !c.Acquire(10) {
			t.Fatalf("iteration %d: expected Acquire to succeed", i)
		}
		c.Release(10)
	}
}

// --- Status ---

func TestStatus_InitiallyZeroUtilization(t *testing.T) {
	c := New(100, time.Millisecond)
	s := c.Status()
	if s.Pending != 0 {
		t.Errorf("expected 0 pending, got %d", s.Pending)
	}
	if s.Utilization != 0 {
		t.Errorf("expected 0 utilization, got %f", s.Utilization)
	}
	if s.ShouldBlock {
		t.Error("expected ShouldBlock=false when empty")
	}
}

func TestStatus_PendingUpdatedAfterAcquire(t *testing.T) {
	c := New(100, time.Millisecond)
	c.Acquire(40)
	s := c.Status()
	if s.Pending != 40 {
		t.Errorf("expected 40 pending, got %d", s.Pending)
	}
}

func TestStatus_UtilizationCalculation(t *testing.T) {
	c := New(100, time.Millisecond)
	c.Acquire(50)
	s := c.Status()
	want := 0.5
	if s.Utilization != want {
		t.Errorf("expected utilization %.2f, got %.2f", want, s.Utilization)
	}
}

func TestStatus_MaxPendingReported(t *testing.T) {
	c := New(200, time.Millisecond)
	s := c.Status()
	if s.MaxPending != 200 {
		t.Errorf("expected max_pending=200, got %d", s.MaxPending)
	}
}

// --- ShouldBlock threshold ---

func TestStatus_ShouldBlockAbove90Percent(t *testing.T) {
	c := New(100, time.Millisecond)
	c.Acquire(91) // 91% utilization
	s := c.Status()
	if !s.ShouldBlock {
		t.Error("expected ShouldBlock=true at 91% utilization")
	}
}

func TestStatus_ShouldNotBlockAt90Percent(t *testing.T) {
	c := New(100, time.Millisecond)
	c.Acquire(90) // exactly 90%
	s := c.Status()
	if s.ShouldBlock {
		t.Error("expected ShouldBlock=false at exactly 90% utilization (threshold is >0.9)")
	}
}

func TestStatus_ShouldNotBlockBelow90Percent(t *testing.T) {
	c := New(100, time.Millisecond)
	c.Acquire(50)
	s := c.Status()
	if s.ShouldBlock {
		t.Error("expected ShouldBlock=false at 50% utilization")
	}
}

// --- WaitIfNeeded ---

func TestWaitIfNeeded_DoesNotBlockWhenLowUtilization(t *testing.T) {
	c := New(100, 50*time.Millisecond)
	c.Acquire(10)

	start := time.Now()
	c.WaitIfNeeded()
	elapsed := time.Since(start)

	// Should return quickly (no sleep needed)
	if elapsed > 20*time.Millisecond {
		t.Errorf("expected no delay at low utilization, took %v", elapsed)
	}
}

func TestWaitIfNeeded_SleepsWhenHighUtilization(t *testing.T) {
	cooldown := 50 * time.Millisecond
	c := New(10, cooldown)
	c.Acquire(10) // 100% utilization → ShouldBlock = true

	start := time.Now()
	c.WaitIfNeeded()
	elapsed := time.Since(start)

	if elapsed < cooldown-5*time.Millisecond {
		t.Errorf("expected cooldown sleep of %v, got %v", cooldown, elapsed)
	}
}

// --- Concurrent access ---

func TestAcquireRelease_ConcurrentSafe(t *testing.T) {
	c := New(1000, time.Millisecond)
	var wg sync.WaitGroup
	acquired := 0
	var mu sync.Mutex

	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if c.Acquire(1) {
				mu.Lock()
				acquired++
				mu.Unlock()
				c.Release(1)
			}
		}()
	}

	wg.Wait()

	// All 200 goroutines should have succeeded (max=1000 >> 200)
	if acquired != 200 {
		t.Errorf("expected 200 successful acquires, got %d", acquired)
	}
}

// --- Edge cases ---

func TestAcquire_ZeroMessages(t *testing.T) {
	c := New(100, time.Millisecond)
	// Acquiring 0 should not fail since 0 <= maxPending
	result := c.Acquire(0)
	if !result {
		t.Error("expected Acquire(0) to succeed")
	}
}

func TestNew_MaxPendingStored(t *testing.T) {
	c := New(42, time.Second)
	s := c.Status()
	if s.MaxPending != 42 {
		t.Errorf("expected max_pending=42, got %d", s.MaxPending)
	}
}
