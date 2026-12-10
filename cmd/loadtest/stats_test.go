package main

import (
	"testing"
	"time"
)

// ms makes the sorted slice 1ms, 2ms, ..., n ms.
func ms(n int) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = time.Duration(i+1) * time.Millisecond
	}
	return out
}

func TestPercentile(t *testing.T) {
	tests := []struct {
		name   string
		sorted []time.Duration
		p      float64
		want   time.Duration
	}{
		{"p50 of 100", ms(100), 50, 50 * time.Millisecond},
		{"p95 of 100", ms(100), 95, 95 * time.Millisecond},
		{"p99 of 100", ms(100), 99, 99 * time.Millisecond},
		{"p100 is the max", ms(100), 100, 100 * time.Millisecond},
		{"p99 of 1000", ms(1000), 99, 990 * time.Millisecond},
		{"p99 of 50 rounds up to the slowest", ms(50), 99, 50 * time.Millisecond},
		{"p50 of 3 is the middle", ms(3), 50, 2 * time.Millisecond},
		{"one value", ms(1), 99, 1 * time.Millisecond},
		{"p0 is the fastest", ms(10), 0, 1 * time.Millisecond},
		{"empty", nil, 99, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := percentile(tt.sorted, tt.p); got != tt.want {
				t.Errorf("percentile(p%v) = %s, want %s", tt.p, got, tt.want)
			}
		})
	}
}

// The example from the explanation: 99 fast requests and one of 5s. The
// average (~60ms) describes nobody; the percentiles show both groups.
func TestAverageHidesTheTail(t *testing.T) {
	sorted := make([]time.Duration, 100)
	for i := range 99 {
		sorted[i] = 10 * time.Millisecond
	}
	sorted[99] = 5 * time.Second

	if got := percentile(sorted, 50); got != 10*time.Millisecond {
		t.Errorf("p50 = %s, want 10ms", got)
	}
	if got := percentile(sorted, 100); got != 5*time.Second {
		t.Errorf("max = %s, want 5s", got)
	}
}
