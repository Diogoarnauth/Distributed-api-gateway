package breaker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestBreaker returns a breaker with a fake clock the test moves by hand,
// so cooldowns take no real time.
func newTestBreaker(threshold int, cooldown time.Duration) (*Breaker, *time.Time) {
	clock := time.Unix(0, 0)
	b := New(threshold, cooldown, nil)
	b.now = func() time.Time { return clock }
	return b, &clock
}

func fail(b *Breaker, n int) {
	for i := 0; i < n; i++ {
		b.Allow()
		b.Record(Failure)
	}
}

func TestOpensAfterThreshold(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)

	fail(b, 2)
	if b.State() != Closed || !b.Allow() {
		t.Fatal("2 failures should keep it closed")
	}
	b.Record(Failure) // 3rd

	if b.State() != Open {
		t.Fatalf("state = %v, want open", b.State())
	}
	if b.Allow() {
		t.Fatal("open breaker must not allow requests")
	}
}

func TestSuccessResetsFailureCount(t *testing.T) {
	b, _ := newTestBreaker(3, time.Second)

	fail(b, 2)
	b.Allow()
	b.Record(Success) // failures must be IN A ROW
	fail(b, 2)

	if b.State() != Closed {
		t.Fatalf("state = %v, want closed (success reset the count)", b.State())
	}
}

func TestHalfOpenAllowsOneProbe(t *testing.T) {
	b, clock := newTestBreaker(1, 10*time.Second)
	fail(b, 1) // open

	*clock = clock.Add(9 * time.Second)
	if b.Allow() {
		t.Fatal("cooldown not over: must stay closed to traffic")
	}

	*clock = clock.Add(time.Second)
	if !b.Allow() {
		t.Fatal("cooldown over: the probe must be allowed")
	}
	if b.State() != HalfOpen {
		t.Fatalf("state = %v, want half-open", b.State())
	}
	if b.Allow() {
		t.Fatal("only ONE probe at a time")
	}
}

func TestProbeSuccessCloses(t *testing.T) {
	b, clock := newTestBreaker(1, time.Second)
	fail(b, 1)
	*clock = clock.Add(time.Second)

	b.Allow()
	b.Record(Success)

	if b.State() != Closed || !b.Allow() {
		t.Fatalf("state = %v, want closed and allowing traffic", b.State())
	}
}

func TestProbeFailureReopens(t *testing.T) {
	b, clock := newTestBreaker(1, time.Second)
	fail(b, 1)
	*clock = clock.Add(time.Second)

	b.Allow()
	b.Record(Failure)

	if b.State() != Open || b.Allow() {
		t.Fatalf("state = %v, want open again", b.State())
	}

	// A full new cooldown is needed before the next probe.
	*clock = clock.Add(time.Second)
	if !b.Allow() {
		t.Fatal("next probe should be allowed after another cooldown")
	}
}

func TestNeutralFreesTheProbe(t *testing.T) {
	b, clock := newTestBreaker(1, time.Second)
	fail(b, 1)
	*clock = clock.Add(time.Second)

	b.Allow()         // probe goes out...
	b.Record(Neutral) // ...but the client canceled: no verdict

	if b.State() != HalfOpen {
		t.Fatalf("state = %v, want still half-open", b.State())
	}
	if !b.Allow() {
		t.Fatal("another request must be able to probe, or it would be stuck forever")
	}
}

func TestOnlyOneProbeUnderConcurrency(t *testing.T) {
	b, clock := newTestBreaker(1, time.Second)
	fail(b, 1)
	*clock = clock.Add(time.Second)

	var allowed atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()

	if allowed.Load() != 1 {
		t.Fatalf("%d goroutines got through, want exactly 1 probe", allowed.Load())
	}
}
