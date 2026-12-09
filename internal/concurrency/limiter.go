// Package concurrency limits how many requests are in flight at once (M4.2).
//
// Rate limiting caps how many requests ARRIVE per second. What exhausts an
// upstream, though, is how many it is handling AT THE SAME TIME, and by
// Little's law that is:
//
//	in flight = arrivals per second x time each one takes
//
// so an upstream that slows down piles up requests even when traffic doesn't
// grow (200/s x 0.05s = 10 in flight; 200/s x 5s = 1000). A fixed number of
// slots per upstream stops that pile-up.
//
// The limiter is a semaphore built from a buffered channel: each slot is a
// place in the channel. Taking a slot is putting a value in; giving it back
// is taking one out. Channels are already safe for many goroutines, so no
// mutex is needed.
//
// It only limits who gets IN; it never kicks anyone out. How long a request
// may stay is bounded by the timeouts from M3.
//
// TryAcquire never waits. Acquire (M4.3) waits a little for a slot: Go hands
// a freed slot straight to the goroutine that has waited longest on this
// limiter (first come, first served), before any newcomer.
package concurrency

import (
	"context"
	"errors"
	"time"
)

// ErrWaitTimeout: no slot became free within the allowed wait.
var ErrWaitTimeout = errors.New("timed out waiting for a free slot")

// Limiter allows at most a fixed number of holders at once.
// A nil *Limiter means "no limit": every method works and allows everything,
// so callers don't need to check whether a limit is configured.
type Limiter struct {
	slots chan struct{}
}

// New returns a limiter with max slots, or nil (unlimited) if max <= 0.
func New(max int) *Limiter {
	if max <= 0 {
		return nil
	}

	return &Limiter{slots: make(chan struct{}, max)}
}

// TryAcquire takes a slot if one is free. It never waits: when all slots are
// taken it returns false at once (waiting in a queue is M4.3's topic).
// Every true must be matched by exactly one Release.
func (l *Limiter) TryAcquire() bool {
	if l == nil {
		return true
	}

	select {
	case l.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// Acquire waits up to maxWait for a slot. It returns nil once it holds one,
// ErrWaitTimeout if none freed up in time, or ctx's error if the context
// ended first (client left, total budget ran out). A nil error must be
// matched by exactly one Release.
//
// The select waits for whichever happens FIRST: a slot frees up (the send
// into the channel succeeds), the timer fires, or the context ends. It is
// TryAcquire's select without the `default` case, which meant "don't wait".
func (l *Limiter) Acquire(ctx context.Context, maxWait time.Duration) error {
	if l == nil {
		return nil
	}

	timer := time.NewTimer(maxWait)
	defer timer.Stop()

	select {
	case l.slots <- struct{}{}:
		return nil
	case <-timer.C:
		return ErrWaitTimeout
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release gives a slot back.
func (l *Limiter) Release() {
	if l == nil {
		return
	}

	<-l.slots
}

// InUse returns how many slots are taken (for tests and metrics).
func (l *Limiter) InUse() int {
	if l == nil {
		return 0
	}

	return len(l.slots)
}
