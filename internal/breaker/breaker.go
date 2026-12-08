// Package breaker implements a circuit breaker: it stops sending traffic to
// an upstream that keeps failing, and later lets one test request through to
// see if it has recovered.
//
// Without it, a hung upstream costs every request routed to it a full
// timeout (10s), for as long as it stays broken: the gateway never learns.
// With it, after a few failures in a row the upstream is skipped at once
// (fail fast), and only one request every cooldown is spent checking on it.
//
// Three states, like a household circuit breaker:
//
//	         failures in a row >= threshold
//	CLOSED ─────────────────────────────────► OPEN
//	  ▲                                         │
//	  │ probe succeeded                         │ cooldown passed
//	  │                                         ▼
//	  └─────────────────────────────────── HALF-OPEN
//	              probe failed -> back to OPEN
//
//	Closed     normal: requests go through; consecutive failures are counted
//	Open       the upstream is skipped without trying it
//	Half-open  exactly ONE request (the probe) may go through to test it
//
// The breaker knows nothing about HTTP: the caller decides what counts as a
// success, a failure, or neither (see Result).
package breaker

import (
	"sync"
	"time"
)

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	default:
		return "half-open"
	}
}

// Result is the outcome of one request, as seen by the breaker.
type Result int

const (
	// Success: the upstream answered normally. Resets the failure count.
	Success Result = iota

	// Failure: the upstream looks unhealthy (connection error, timeout,
	// 502/503/504).
	Failure

	// Neutral: says nothing about the upstream's health, e.g. the client
	// canceled. Counts neither way, but frees the half-open probe slot so
	// another request can test the upstream.
	Neutral
)

// Breaker is safe for concurrent use: every request runs in its own
// goroutine and they all read and change the same state, so a mutex guards
// it.
type Breaker struct {
	mu       sync.Mutex
	state    State
	failures int       // consecutive failures while closed
	openedAt time.Time // when it last opened
	probing  bool      // a half-open probe is in flight

	threshold int
	cooldown  time.Duration

	// onChange is called on every state change (for logs). It runs while
	// the lock is held, so it must be quick and must not call the breaker.
	onChange func(from, to State)

	now func() time.Time // time.Now, replaceable in tests
}

func New(threshold int, cooldown time.Duration, onChange func(from, to State)) *Breaker {
	if onChange == nil {
		onChange = func(from, to State) {}
	}

	return &Breaker{
		threshold: threshold,
		cooldown:  cooldown,
		onChange:  onChange,
		now:       time.Now,
	}
}

// Allow reports whether a request may be sent to the upstream now. Every
// call that returns true must be followed by exactly one Record.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Closed:
		return true

	case Open:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false // still cooling down: skip this upstream
		}

		// Cooldown over: this request becomes the probe.
		b.setState(HalfOpen)
		b.probing = true
		return true

	default: // HalfOpen
		if b.probing {
			return false // someone is already testing it
		}

		b.probing = true
		return true
	}
}

// Record reports the outcome of a request that Allow let through.
func (b *Breaker) Record(r Result) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch r {
	case Success:
		b.failures = 0
		b.probing = false
		if b.state != Closed {
			b.setState(Closed) // the probe worked: back to normal
		}

	case Failure:
		switch b.state {
		case Closed:
			b.failures++
			if b.failures >= b.threshold {
				b.trip()
			}

		case HalfOpen:
			b.trip() // the probe failed: wait another cooldown

		case Open:
			// A slow request that started before the breaker opened.
			// Nothing to do: it is already open.
		}

	case Neutral:
		if b.state == HalfOpen {
			b.probing = false // let another request be the probe
		}
	}
}

// State returns the current state (for logs and tests).
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.state
}

// trip opens the breaker. Caller holds the lock.
func (b *Breaker) trip() {
	b.failures = 0
	b.probing = false
	b.openedAt = b.now()
	b.setState(Open)
}

// setState changes the state and reports it. Caller holds the lock.
func (b *Breaker) setState(to State) {
	from := b.state
	b.state = to
	b.onChange(from, to)
}
