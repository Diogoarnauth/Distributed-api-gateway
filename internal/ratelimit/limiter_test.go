package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestLimiter uses a fake clock the test moves by hand.
func newTestLimiter(rate float64, burst int) (*Limiter, *time.Time) {
	clock := time.Unix(0, 0)
	l := New(rate, burst)
	l.now = func() time.Time { return clock }
	return l, &clock
}

func allowN(l *Limiter, key string, n int) int {
	allowed := 0
	for i := 0; i < n; i++ {
		if ok, _ := l.Allow(key); ok {
			allowed++
		}
	}
	return allowed
}

func TestBurstThenReject(t *testing.T) {
	l, _ := newTestLimiter(10, 20)

	if got := allowN(l, "1.2.3.4", 25); got != 20 {
		t.Fatalf("allowed %d of 25 at once, want the burst of 20", got)
	}
}

func TestRefillsOverTime(t *testing.T) {
	l, clock := newTestLimiter(10, 20) // 1 token every 100ms
	allowN(l, "c", 20)                 // empty the bucket

	*clock = clock.Add(99 * time.Millisecond)
	if ok, _ := l.Allow("c"); ok {
		t.Fatal("99ms: not a whole token yet")
	}

	*clock = clock.Add(1 * time.Millisecond)
	if ok, _ := l.Allow("c"); !ok {
		t.Fatal("100ms: one token should have arrived")
	}

	*clock = clock.Add(500 * time.Millisecond)
	if got := allowN(l, "c", 10); got != 5 {
		t.Fatalf("500ms later: allowed %d, want 5", got)
	}
}

func TestManySmallRefillsAddUp(t *testing.T) {
	// 10 refills of 10ms at 10/s must make exactly one token. With float64
	// tokens this can end at 0.9999999 and wrongly reject.
	l, clock := newTestLimiter(10, 1)
	allowN(l, "c", 1) // empty

	// 9 steps of 10ms: each call is rejected but adds 0.1 token.
	for i := 0; i < 9; i++ {
		*clock = clock.Add(10 * time.Millisecond)
		if ok, _ := l.Allow("c"); ok {
			t.Fatalf("step %d: allowed before a whole token", i+1)
		}
	}

	// The 10th step completes exactly one token.
	*clock = clock.Add(10 * time.Millisecond)
	if ok, _ := l.Allow("c"); !ok {
		t.Fatal("ten 10ms refills at 10/s should add up to one whole token")
	}
}

func TestBucketIsCapped(t *testing.T) {
	l, clock := newTestLimiter(10, 5)
	allowN(l, "c", 5)

	*clock = clock.Add(time.Hour) // a long break earns at most the burst

	if got := allowN(l, "c", 100); got != 5 {
		t.Fatalf("after an hour: allowed %d, want the cap of 5", got)
	}
}

func TestClientsAreIndependent(t *testing.T) {
	l, _ := newTestLimiter(1, 3)

	allowN(l, "abuser", 100)

	if got := allowN(l, "someone-else", 3); got != 3 {
		t.Fatalf("other client allowed %d, want its own full burst of 3", got)
	}
}

func TestRetryAfter(t *testing.T) {
	l, clock := newTestLimiter(2, 1) // 1 token every 500ms
	l.Allow("c")

	*clock = clock.Add(200 * time.Millisecond)
	ok, wait := l.Allow("c")
	if ok {
		t.Fatal("expected rejection")
	}
	if wait != 300*time.Millisecond {
		t.Errorf("wait = %v, want 300ms until the next token", wait)
	}
	if got := RetryAfterSeconds(wait); got != 1 {
		t.Errorf("Retry-After = %d, want 1 (rounded up)", got)
	}
}

func TestCleanupDropsOnlyIdleBuckets(t *testing.T) {
	l, clock := newTestLimiter(10, 20) // refills fully in 2s
	l.Allow("old")

	*clock = clock.Add(90 * time.Second)
	l.Allow("recent")

	l.Cleanup(time.Minute)

	if l.Len() != 1 {
		t.Fatalf("buckets = %d, want 1 (only 'recent' kept)", l.Len())
	}
}

func TestCleanupWaitsForFullRefill(t *testing.T) {
	// 0.01 token/s, burst 10: an empty bucket needs 1000s to fill. Deleting
	// it after 1 minute would give the client a free full bucket.
	l, clock := newTestLimiter(0.01, 10)
	allowN(l, "c", 10)

	*clock = clock.Add(2 * time.Minute)
	l.Cleanup(time.Minute)

	if l.Len() != 1 {
		t.Fatal("bucket deleted before it could have refilled")
	}
	// In 2 minutes it earned 1.2 tokens: one request, not a full bucket.
	if got := allowN(l, "c", 10); got != 1 {
		t.Fatalf("allowed %d, want 1 (earned), not 10 (free full bucket)", got)
	}
}

func TestConcurrentAllow(t *testing.T) {
	// 200 goroutines at once on one bucket of 50: exactly 50 pass.
	l, _ := newTestLimiter(1, 50)

	var allowed atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, _ := l.Allow("c"); ok {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()

	if allowed.Load() != 50 {
		t.Fatalf("allowed %d, want exactly 50", allowed.Load())
	}
}
