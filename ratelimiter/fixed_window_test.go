package ratelimiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *fakeClock) NewTimer(d time.Duration) *time.Timer {
	return time.NewTimer(d)
}

func TestFixedWindowRL_Allow_WithinLimitAndReject(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	rl := newFixedWindowRL(time.Second, 3, clk)

	for i := range 3 {
		if !rl.Allow("user-1") {
			t.Fatalf("request %d: expected allowed, got rejected", i+1)
		}
	}

	if rl.Allow("user-1") {
		t.Fatal("request 4: expected rejected once limit is reached")
	}
}

func TestFixedWindowRL_Allow_WindowReset(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	rl := newFixedWindowRL(time.Second, 2, clk)

	if !rl.Allow("k") || !rl.Allow("k") {
		t.Fatal("expected first two requests to be allowed")
	}
	if rl.Allow("k") {
		t.Fatal("expected third request to be rejected before window ends")
	}

	clk.Advance(999 * time.Millisecond)
	if rl.Allow("k") {
		t.Fatal("expected request to still be rejected just before window expires")
	}

	clk.Advance(time.Millisecond)
	if !rl.Allow("k") || !rl.Allow("k") {
		t.Fatal("expected requests to be allowed after window resets")
	}
	if rl.Allow("k") {
		t.Fatal("expected request to be rejected after exhausting new window")
	}
}

func TestFixedWindowRL_Allow_IndependentKeys(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	rl := newFixedWindowRL(time.Second, 1, clk)

	if !rl.Allow("a") {
		t.Fatal("expected key a to be allowed")
	}
	if rl.Allow("a") {
		t.Fatal("expected second request for key a to be rejected")
	}
	if !rl.Allow("b") {
		t.Fatal("expected key b to have its own independent limit")
	}
}

func TestFixedWindowRL_Allow_ZeroOrNegativeLimit(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	for _, limit := range []int64{0, -5} {
		rl := newFixedWindowRL(time.Second, limit, clk)
		if rl.Allow("k") {
			t.Fatalf("limit %d: expected rejected", limit)
		}
	}
}

func TestFixedWindowRL_Allow_Concurrent(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	const limit = 10
	rl := newFixedWindowRL(time.Second, limit, clk)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if rl.Allow("shared") {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()

	if got := allowed.Load(); got != limit {
		t.Fatalf("expected exactly %d allowed requests, got %d", limit, got)
	}
}

func TestFixedWindowRL_Wait_ImmediateWhenAllowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := NewFixedWindowRL(time.Second, 1)
		start := time.Now()

		if err := rl.Wait(context.Background(), "k"); err != nil {
			t.Fatalf("expected nil error, got %v", err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("expected immediate return, waited %v", elapsed)
		}
	})
}

func TestFixedWindowRL_Wait_AlreadyCanceledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := NewFixedWindowRL(time.Second, 1)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := rl.Wait(ctx, "k")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func TestFixedWindowRL_Wait_WaitsUntilWindowResets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := NewFixedWindowRL(time.Second, 1)

		if !rl.Allow("k") {
			t.Fatal("expected initial request to be allowed")
		}

		time.Sleep(400 * time.Millisecond)

		start := time.Now()
		if err := rl.Wait(context.Background(), "k"); err != nil {
			t.Fatalf("expected nil error, got %v", err)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("expected wait of 600ms (remaining window), waited %v", elapsed)
		}
	})
}

func TestFixedWindowRL_Wait_CanceledWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := NewFixedWindowRL(time.Second, 1)
		if !rl.Allow("k") {
			t.Fatal("expected initial request to be allowed")
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- rl.Wait(ctx, "k")
		}()

		time.Sleep(200 * time.Millisecond)
		cancel()

		err := <-done
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func TestFixedWindowRL_Wait_DeadlineExceeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := NewFixedWindowRL(time.Second, 1)
		if !rl.Allow("k") {
			t.Fatal("expected initial request to be allowed")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()

		err := rl.Wait(ctx, "k")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	})
}

func TestFixedWindowRL_Wait_ConcurrentCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rl := NewFixedWindowRL(time.Second, 1)
		const callers = 3

		start := time.Now()
		errs := make(chan error, callers)
		for range callers {
			go func() {
				errs <- rl.Wait(context.Background(), "k")
			}()
		}

		for range callers {
			if err := <-errs; err != nil {
				t.Fatalf("expected nil error, got %v", err)
			}
		}

		if elapsed := time.Since(start); elapsed != (callers-1)*time.Second {
			t.Fatalf("expected total wait of %v, got %v", (callers-1)*time.Second, elapsed)
		}
	})
}
