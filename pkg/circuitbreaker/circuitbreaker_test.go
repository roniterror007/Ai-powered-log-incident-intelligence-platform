package circuitbreaker

import (
	"errors"
	"sync"
	"testing"
	"time"
)

var errTest = errors.New("test error")

// --- Initial state ---

func TestNew_StartsInClosedState(t *testing.T) {
	cb := New(5, 3, 30*time.Second)
	if cb.GetState() != Closed {
		t.Errorf("expected initial state Closed, got %s", cb.GetState())
	}
}

// --- CLOSED → OPEN transition ---

func TestExecute_OpenAfterFailureThreshold(t *testing.T) {
	cb := New(5, 3, 30*time.Second)
	fail := func() error { return errTest }

	for i := 0; i < 5; i++ {
		cb.Execute(fail) //nolint
	}
	if cb.GetState() != Open {
		t.Errorf("expected Open after 5 failures, got %s", cb.GetState())
	}
}

func TestExecute_RemainsClosedBelowThreshold(t *testing.T) {
	cb := New(5, 3, 30*time.Second)
	fail := func() error { return errTest }

	for i := 0; i < 4; i++ {
		cb.Execute(fail) //nolint
	}
	if cb.GetState() != Closed {
		t.Errorf("expected Closed after 4 failures (threshold=5), got %s", cb.GetState())
	}
}

// --- OPEN state: reject requests ---

func TestExecute_RejectsWhenOpen(t *testing.T) {
	cb := New(1, 1, 30*time.Second)
	cb.Execute(func() error { return errTest }) //nolint — opens the breaker

	err := cb.Execute(func() error { return nil })
	if !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("expected ErrCircuitOpen, got %v", err)
	}
}

// --- OPEN → HALF_OPEN transition ---

func TestExecute_TransitionsToHalfOpenAfterTimeout(t *testing.T) {
	cb := New(1, 1, 20*time.Millisecond)
	cb.Execute(func() error { return errTest }) //nolint — opens the breaker

	if cb.GetState() != Open {
		t.Fatalf("expected Open state")
	}

	time.Sleep(30 * time.Millisecond) // wait for timeout to elapse

	// Next Execute should be allowed (half-open probe)
	called := false
	cb.Execute(func() error { //nolint
		called = true
		return nil
	})

	if !called {
		t.Error("expected function to be called in half-open state")
	}
}

// --- HALF_OPEN → CLOSED transition ---

func TestExecute_ClosesAfterSuccessThresholdInHalfOpen(t *testing.T) {
	cb := New(1, 2, 10*time.Millisecond)
	// Force open
	cb.Execute(func() error { return errTest }) //nolint

	time.Sleep(20 * time.Millisecond)

	// Two successful calls should close the breaker
	for i := 0; i < 2; i++ {
		err := cb.Execute(func() error { return nil })
		if err != nil && !errors.Is(err, ErrCircuitOpen) {
			t.Fatalf("unexpected error in half-open probe: %v", err)
		}
	}

	if cb.GetState() != Closed {
		t.Errorf("expected Closed after successful probes, got %s", cb.GetState())
	}
}

// --- HALF_OPEN → OPEN on failure ---

func TestExecute_ReopensOnFailureInHalfOpen(t *testing.T) {
	cb := New(1, 3, 10*time.Millisecond)
	cb.Execute(func() error { return errTest }) //nolint

	time.Sleep(20 * time.Millisecond)

	// Failure in half-open should re-open
	cb.Execute(func() error { return errTest }) //nolint

	if cb.GetState() != Open {
		t.Errorf("expected Open after half-open failure, got %s", cb.GetState())
	}
}

// --- Success in closed state resets failure count ---

func TestExecute_SuccessResetFailureCount(t *testing.T) {
	cb := New(5, 3, 30*time.Second)
	fail := func() error { return errTest }
	succeed := func() error { return nil }

	// 4 failures, then 1 success → should reset and not open
	for i := 0; i < 4; i++ {
		cb.Execute(fail) //nolint
	}
	cb.Execute(succeed) //nolint

	// 4 more failures should not open yet (count reset)
	for i := 0; i < 4; i++ {
		cb.Execute(fail) //nolint
	}
	if cb.GetState() != Closed {
		t.Errorf("expected Closed (failure count reset by success), got %s", cb.GetState())
	}
}

// --- State.String() ---

func TestState_String(t *testing.T) {
	tests := []struct {
		state    State
		expected string
	}{
		{Closed, "closed"},
		{Open, "open"},
		{HalfOpen, "half-open"},
		{State(99), "unknown"},
	}
	for _, tt := range tests {
		got := tt.state.String()
		if got != tt.expected {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, got, tt.expected)
		}
	}
}

// --- ErrCircuitOpen ---

func TestErrCircuitOpen_IsError(t *testing.T) {
	if ErrCircuitOpen == nil {
		t.Fatal("ErrCircuitOpen should not be nil")
	}
	if ErrCircuitOpen.Error() == "" {
		t.Error("ErrCircuitOpen should have a non-empty message")
	}
}

// --- Concurrent access ---

func TestCircuitBreaker_ConcurrentSafe(t *testing.T) {
	cb := New(10, 5, 10*time.Millisecond)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%3 == 0 {
				cb.Execute(func() error { return errTest }) //nolint
			} else {
				cb.Execute(func() error { return nil }) //nolint
			}
			cb.GetState()
		}(i)
	}
	wg.Wait()
	// Just verify no panic or data race — state can be anything
}

// --- Execute returns the wrapped error ---

func TestExecute_ReturnsWrappedError(t *testing.T) {
	cb := New(5, 3, 30*time.Second)
	want := errors.New("specific error")
	err := cb.Execute(func() error { return want })
	if !errors.Is(err, want) {
		t.Errorf("expected error %v, got %v", want, err)
	}
}

func TestExecute_ReturnsNilOnSuccess(t *testing.T) {
	cb := New(5, 3, 30*time.Second)
	err := cb.Execute(func() error { return nil })
	if err != nil {
		t.Errorf("expected nil error on success, got %v", err)
	}
}
