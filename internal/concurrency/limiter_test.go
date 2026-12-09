package concurrency

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAcquireUpToMax(t *testing.T) {
	l := New(2)

	if !l.TryAcquire() || !l.TryAcquire() {
		t.Fatal("first 2 acquires should succeed")
	}
	if l.TryAcquire() {
		t.Fatal("3rd acquire should fail: all slots taken")
	}

	l.Release()

	if !l.TryAcquire() {
		t.Fatal("a released slot should be free again")
	}
	if l.InUse() != 2 {
		t.Fatalf("in use = %d, want 2", l.InUse())
	}
}

func TestNilMeansUnlimited(t *testing.T) {
	l := New(0) // no limit configured

	if l != nil {
		t.Fatal("max 0 should give a nil (unlimited) limiter")
	}

	for i := 0; i < 1000; i++ {
		if !l.TryAcquire() {
			t.Fatal("unlimited limiter refused")
		}
	}
	l.Release() // must not panic
}

func TestConcurrentAcquire(t *testing.T) {
	// 100 goroutines race for 10 slots: exactly 10 win.
	l := New(10)

	var got atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if l.TryAcquire() {
				got.Add(1)
			}
		}()
	}
	wg.Wait()

	if got.Load() != 10 {
		t.Fatalf("%d acquired, want exactly 10", got.Load())
	}
}

func TestAcquireWaitsForARelease(t *testing.T) {
	l := New(1)
	l.TryAcquire() // the only slot is taken

	go func() {
		time.Sleep(20 * time.Millisecond)
		l.Release() // ...and freed shortly after
	}()

	if err := l.Acquire(context.Background(), time.Second); err != nil {
		t.Fatalf("Acquire = %v, want the freed slot", err)
	}
}

func TestAcquireTimesOut(t *testing.T) {
	l := New(1)
	l.TryAcquire()

	start := time.Now()
	err := l.Acquire(context.Background(), 50*time.Millisecond)

	if !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("Acquire = %v, want ErrWaitTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Errorf("gave up after %v, before the 50ms wait", elapsed)
	}
}

func TestAcquireStopsWhenContextEnds(t *testing.T) {
	l := New(1)
	l.TryAcquire()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel() // the client leaves
	}()

	if err := l.Acquire(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire = %v, want context.Canceled", err)
	}
}

func TestFreedSlotGoesToTheOldestWaiter(t *testing.T) {
	l := New(1)
	l.TryAcquire()

	order := make(chan int, 2)

	for i := 1; i <= 2; i++ {
		go func() {
			if l.Acquire(context.Background(), time.Second) == nil {
				order <- i
				l.Release()
			}
		}()
		time.Sleep(20 * time.Millisecond) // waiter 1 queues before waiter 2
	}

	l.Release()

	if first := <-order; first != 1 {
		t.Fatalf("waiter %d got the slot first, want 1 (FIFO)", first)
	}
	<-order
}
