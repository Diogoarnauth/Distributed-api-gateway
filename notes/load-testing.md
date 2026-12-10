# Load testing (M4.4)

## Percentiles
Sort all request latencies, fastest first. **pX = the latency below which X% of requests are.**
- **p50** (median): the normal request.
- **p95 / p99**: the slow ones; p99 = only 1 in 100 was slower.
- **The tail**: the few requests much slower than normal (the long thin end of the histogram).

The **average lies**: 99 × 10ms + 1 × 5s → average ≈ 60ms, a time no request had. Always look at p50 *and* p99.
The tail matters because a page making 50 calls almost always hits one slow call, and the page is only as fast as its slowest call.

## Open vs closed model
- **Open (fixed rate)**: send N req/s no matter what. Real users behave like this. ✅
- **Closed (K clients in a loop)**: each client waits for its answer before sending again → when the server slows down, the load drops by itself and **hides the overload**. ❌
- Measure latency from the **scheduled** send time, so the generator's own lateness isn't silently dropped (*coordinated omission*).

## Setup
```
go run ./cmd/slowupstream -delay 50ms -max 20     # capacity = 20 / 50ms = 400 req/s (Little's law)
go run . -config <config>.json                    # gateway on :8080
go run ./cmd/loadtest -rate 600 -duration 10s     # fixed-rate load + report
```

## Results (2026-12-10, 1 upstream, 50ms, max 20 in parallel = ~400 req/s)

| Config | Load | Status | p50 | p99 |
|---|---|---|---|---|
| no limits | 100/s | 100% 200 | 52ms | 53ms |
| no limits | 300/s | 100% 200 | 52ms | 53ms |
| no limits | **600/s** | 100% 200 | **2.6s** | **5.2s** |
| no limits | **1000/s** | 65% 200, **35% 504** | **7.7s** | **10s** |
| `max_concurrency: 20` | 600/s | 64% 200, 36% 503 | 51ms | 53ms |
| `max_concurrency: 20` | 1000/s | 38% 200, 62% 503 (in ~1ms) | 1.4ms | 53ms (200s: 58ms) |
| + `queue {50, 200ms}` | 600/s | 65% 200, 35% 503 | 150ms | 193ms |

Spike: 300/s base + extra 300/s for 1s:

| Config | 503s | p99 |
|---|---|---|
| `max_concurrency` only | 216 | 53ms |
| + queue | **158** (−27%) | 185–188ms |

## Lessons
- **Below capacity nothing matters**: p99 ≈ the upstream's own 50ms.
- **Above capacity without limits, everyone suffers**: requests pile up, latency grows every second (2.6s → 10s), then timeouts (504). The upstream served *more* 200s, but seconds late, when real users had already left.
- **With a concurrency limit, the system protects itself**: the excess gets a fast 503 + `Retry-After`; the accepted requests stay at ~53ms. Throughput stays at capacity (~384 req/s of 200s at both 600/s and 1000/s).
- **A queue only helps short spikes.** Under constant overload it's always full: it just adds latency (53ms → 194ms) and saves almost nothing. In a spike it turns some 503s into 200s, paid for with waiting time. Keep it small and short.
- Retry budget (M3.3) visible at 1000/s: ~3500 timeouts, only 4 retries → no retry storm.

## Analogy
A restaurant with 20 tables. Without a doorman, everyone gets in and waits an hour for food. With a doorman (concurrency limit), the extra guests are told "full, come back later" at once, and the seated ones eat on time. A small waiting area at the door (queue) helps when a group arrives at once, but if the street is always full, it only makes people wait longer before being turned away.
