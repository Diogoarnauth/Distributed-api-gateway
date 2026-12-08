// Package ratelimit limits how many requests each client may send, with a
// token bucket per client.
//
// Each client (key, e.g. its IP) has a bucket that holds up to `burst`
// tokens and refills continuously at `rate` tokens per second. Every request
// takes one token; an empty bucket means "too many requests" (429).
//
//	normal client (3 req/s, rate 10)  bucket never empties: all pass
//	short spike (20 at once)          spends the burst, all pass
//	abuse (100 req/s)                 ~10/s pass, the rest are rejected
//
// No timer refills the buckets. Each bucket remembers its tokens and when it
// was last updated; when its client comes back, the tokens earned since then
// (elapsed seconds x rate) are added in one go. Nobody looks at a bucket
// between two requests of its client, so the result is the same as filling
// it continuously. Only the bucket of the client making the request is
// touched (map lookup by key); the others stay as they are.
//
// Idle buckets are deleted by Cleanup: a bucket unused long enough to be full
// again is identical to a new one (new buckets start full), so dropping it
// changes nothing and keeps the map from growing with every client ever
// seen.
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

// Tokens are counted in millionths with integers, not float64, so adding
// many small refills never ends up a hair short of a whole token (the same
// trap as 0.1 + 0.1 + ... in the retry budget).
const micro = 1_000_000

// Limiter holds one token bucket per client key. Safe for concurrent use.
type Limiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket // key (client IP) -> its bucket

	rate  float64 // tokens added per second
	burst int64   // bucket capacity, in micro-tokens

	now func() time.Time // time.Now, replaceable in tests
}

type bucket struct {
	tokens int64     // micro-tokens available
	last   time.Time // when tokens was last brought up to date
}

func New(requestsPerSecond float64, burst int) *Limiter {
	return &Limiter{
		buckets: make(map[string]*bucket),
		rate:    requestsPerSecond,
		burst:   int64(burst) * micro,
		now:     time.Now,
	}
}

// Allow takes one token from key's bucket. If the bucket is empty it returns
// false and how long until the next token arrives (for Retry-After).
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()

	b, ok := l.buckets[key]
	if !ok {
		// First request (or first since cleanup): start full.
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}

	// Refill with what was earned since the last update, up to the cap.
	earned := int64(now.Sub(b.last).Seconds() * l.rate * micro)
	b.tokens = min(b.tokens+earned, l.burst)
	b.last = now

	if b.tokens >= micro {
		b.tokens -= micro
		return true, 0
	}

	// Not enough for one token: time until the missing part refills.
	missing := float64(micro - b.tokens)
	wait := time.Duration(missing / (l.rate * micro) * float64(time.Second))

	return false, wait
}

// refillTime is how long an empty bucket takes to fill up completely.
func (l *Limiter) refillTime() time.Duration {
	return time.Duration(float64(l.burst) / micro / l.rate * float64(time.Second))
}

// Cleanup deletes buckets unused for longer than idle. A deleted bucket is
// recreated full on the client's next request, so idle is raised to at least
// the full refill time: deleting earlier would hand the client a full bucket
// it had not earned yet.
func (l *Limiter) Cleanup(idle time.Duration) {
	idle = max(idle, l.refillTime())

	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()

	for key, b := range l.buckets {
		if now.Sub(b.last) > idle {
			delete(l.buckets, key)
		}
	}
}

// RunCleanup calls Cleanup every interval until ctx is canceled. Unlike the
// refill, this needs a timer: a client that never comes back never triggers
// anything, so only a periodic task can notice its bucket.
func (l *Limiter) RunCleanup(ctx context.Context, interval, idle time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			l.Cleanup(idle)
		case <-ctx.Done():
			return
		}
	}
}

// Len returns how many buckets are in memory (for tests and metrics).
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return len(l.buckets)
}

// RetryAfterSeconds rounds a wait up to whole seconds, as the Retry-After
// header requires, never less than 1.
func RetryAfterSeconds(wait time.Duration) int {
	return max(1, int(math.Ceil(wait.Seconds())))
}
