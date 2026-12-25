package ratelimiter

import (
	"context"
	"sync"
	"time"
)

type Clock interface {
	Now() time.Time
	NewTimer(duration time.Duration) *time.Timer
}

type realClock struct{}

// NewTimer implements [Clock].
func (r *realClock) NewTimer(duration time.Duration) *time.Timer {
	return time.NewTimer(duration)
}

// Now implements [Clock].
func (r *realClock) Now() time.Time {
	return time.Now()
}

type windowEntry struct {
	start time.Time
	count int64
}

type FixedWindowRL struct {
	timeWindow             time.Duration
	allowedPerKeyPerWindow int64
	hitCounter             map[string]*windowEntry
	mu                     sync.Mutex
	clock                  Clock
}

func (f *FixedWindowRL) tryAcquire(key string) (allowed bool, wait *time.Duration) {
	if f.allowedPerKeyPerWindow <= 0 {
		return false, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	currentTime := f.clock.Now()
	entry, ok := f.hitCounter[key]
	if !ok || currentTime.Sub(entry.start) >= f.timeWindow {
		f.hitCounter[key] = &windowEntry{
			start: currentTime,
			count: 1,
		}
		return true, nil
	}

	if entry.count >= f.allowedPerKeyPerWindow {
		return false, &f.timeWindow
	}
	entry.count++
	return true, nil
}

// Allow implements [RateLimiter].
func (f *FixedWindowRL) Allow(key string) bool {
	allowed, _ := f.tryAcquire(key)
	return allowed
}

// Wait implements [RateLimiter].
func (f *FixedWindowRL) Wait(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	for {
		allowed, wait := f.tryAcquire(key)
		if allowed {
			return nil
		}
		timer := f.clock.NewTimer(*wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			// try again
		}
	}
}

func newFixedWindowRL(windowDuration time.Duration, allowedHitsPerWindow int64, clock Clock) *FixedWindowRL {
	if clock == nil {
		clock = &realClock{}
	}
	return &FixedWindowRL{
		timeWindow:             windowDuration,
		allowedPerKeyPerWindow: allowedHitsPerWindow,
		hitCounter:             make(map[string]*windowEntry),
		clock:                  clock,
	}
}

func NewFixedWindowRL(duration time.Duration, allowedHits int64) *FixedWindowRL {
	return newFixedWindowRL(duration, allowedHits, nil)
}
