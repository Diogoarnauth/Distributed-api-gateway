package main

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// result is what we keep about one request.
type result struct {
	status  int // 0 = no HTTP answer at all (connection error, client timeout)
	latency time.Duration
}

// percentile returns the latency below which p% of the requests are, from a
// slice that is ALREADY sorted (fastest first). p99 of 1000 requests is the
// 990th one: only 10 were slower.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	// "Nearest rank": the smallest value with at least p% of the requests
	// at or below it.
	rank := int(p / 100 * float64(len(sorted))) // how many are at or below
	if float64(rank) < p/100*float64(len(sorted)) {
		rank++ // round up: p99 of 50 requests is the 50th, not the 49th
	}
	if rank < 1 {
		rank = 1
	}

	return sorted[rank-1]
}

// report prints the status counts and the latency percentiles.
func report(w io.Writer, results []result, elapsed time.Duration) {
	counts := map[int]int{}
	var all, ok []time.Duration

	for _, r := range results {
		counts[r.status]++
		all = append(all, r.latency)
		if r.status == 200 {
			ok = append(ok, r.latency)
		}
	}

	fmt.Fprintf(w, "requests: %d in %s (%.0f/s)\n",
		len(results), elapsed.Round(time.Millisecond), float64(len(results))/elapsed.Seconds())

	codes := make([]int, 0, len(counts))
	for code := range counts {
		codes = append(codes, code)
	}
	sort.Ints(codes)

	var parts []string
	for _, code := range codes {
		name := fmt.Sprint(code)
		if code == 0 {
			name = "error"
		}
		parts = append(parts, fmt.Sprintf("%s=%d", name, counts[code]))
	}
	fmt.Fprintf(w, "status:   %s\n", strings.Join(parts, "  "))

	// Two lines on purpose: a fast 503 is a "good" latency that would hide
	// how slow the real (200) answers are.
	fmt.Fprintf(w, "latency all: %s\n", latencyLine(all))
	fmt.Fprintf(w, "latency 200: %s\n", latencyLine(ok))
}

func latencyLine(latencies []time.Duration) string {
	if len(latencies) == 0 {
		return "-"
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	r := func(d time.Duration) time.Duration {
		if d < 10*time.Millisecond {
			return d.Round(10 * time.Microsecond)
		}
		return d.Round(time.Millisecond)
	}

	return fmt.Sprintf("p50=%s  p95=%s  p99=%s  max=%s",
		r(percentile(latencies, 50)), r(percentile(latencies, 95)),
		r(percentile(latencies, 99)), r(latencies[len(latencies)-1]))
}
