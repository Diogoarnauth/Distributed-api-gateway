// retry_transport.go: picks the upstream for each attempt and retries safely.
//
// Each route has ONE reverse proxy whose Transport is a retryTransport. The
// proxy hands it the outgoing request without a destination; for every
// attempt the retryTransport asks the route's round-robin balancer for the
// next upstream, points the request there and sends it through the real
// http.Transport (transport.go), which still applies the timeouts.
//
//	proxy -> retryTransport.RoundTrip
//	           attempt 1: balancer -> 8082 -> 503        (proxy never sees it)
//	           retry.ShouldRetry? yes -> short random wait (backoff + jitter)
//	           attempt 2: balancer -> 8081 -> 200
//	        <- only the final result goes back to the proxy and the client
//
// Retries must happen here, before the proxy gets a response: once the proxy
// starts writing to the client, the status can't be taken back.
//
// The request body can only be read once, so it is kept in memory (up to
// maxRetryBody) to send it again. A bigger body is streamed once, no retries.
// Whether a failed attempt may be retried is decided by internal/retry: the
// policy (is it safe?) and the route's budget (are retries within ~10% of
// the traffic?).
//
// Each upstream also has a circuit breaker (internal/breaker). When picking
// an upstream, the ones whose breaker is open are skipped, so a broken
// upstream stops costing every request a timeout. If every breaker of the
// route is open, the request fails at once with errNoHealthyUpstream (503).
//
// And each upstream may have a concurrency limit (internal/concurrency, M4.2):
// a fixed number of slots for requests in flight. A full upstream is skipped
// like an open breaker; if every usable one is full, the request fails at
// once with errUpstreamsAtCapacity (503 + Retry-After). A slot is held until
// the response BODY is finished and closed, not just until the headers
// arrive, because the upstream is busy until then (see releasingBody).
//
// With a queue configured (M4.3, backpressure), a request that finds every
// upstream full doesn't fail at once: it waits briefly for a slot
// (waitForSlot). The queue is bounded in size (beyond max_waiting, requests
// are rejected at once: load shedding) and in time (max_wait_ms), because a
// long queue only turns overload into latency for everyone.

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"distributed-api-gateway/internal/balancer"
	"distributed-api-gateway/internal/breaker"
	"distributed-api-gateway/internal/concurrency"
	"distributed-api-gateway/internal/config"
	"distributed-api-gateway/internal/retry"
)

var (
	// errNoHealthyUpstream: every upstream of the route has its breaker
	// open. The proxy answers 503 right away instead of trying a
	// known-broken one.
	errNoHealthyUpstream = errors.New("no healthy upstream: all circuit breakers are open")

	// errUpstreamsAtCapacity: every upstream that could take the request
	// already has max_concurrency requests in flight. The proxy answers 503
	// with Retry-After instead of piling more onto them.
	errUpstreamsAtCapacity = errors.New("all upstreams are at their concurrency limit")
)

const (
	// maxAttempts counts the first try: 2 means at most one retry, so a
	// failing upstream gets at most 2x the traffic.
	maxAttempts = 2

	// maxRetryBody is the largest request body kept in memory for retries.
	maxRetryBody = 1 << 20 // 1 MiB

	// Wait before a retry: a random value in [min, max) (jitter), so many
	// requests failing together don't all retry at the same instant. Short,
	// because the retry goes to a different upstream.
	retryBackoffMin = 25 * time.Millisecond
	retryBackoffMax = 100 * time.Millisecond

	// Retry budget (internal/retry/budget.go): retries may use at most ~10%
	// of the route's traffic, with up to 10 saved-up retries for bursts.
	retryBudgetRatio = 0.1
	retryBudgetMax   = 10
)

type retryTransport struct {
	upstreams []*url.URL
	breakers  []*breaker.Breaker     // breakers[i] guards upstreams[i]
	limits    []*concurrency.Limiter // limits[i]: slots of upstreams[i] (nil = no limit)
	balancer  *balancer.RoundRobin
	budget    *retry.Budget     // per route: one route's failures don't spend another's
	next      http.RoundTripper // the real http.Transport with the timeouts

	// Queue (nil queue config = no queue): how many requests of this route
	// may wait for a slot, for how long, and how many are waiting now.
	maxWaiting int64
	maxWait    time.Duration
	waiting    atomic.Int64
}

func newRetryTransport(upstreams []*url.URL, next http.RoundTripper, opts Options, route config.Route) *retryTransport {
	maxConcurrency := route.MaxConcurrency

	breakers := make([]*breaker.Breaker, len(upstreams))
	limits := make([]*concurrency.Limiter, len(upstreams))

	for i, u := range upstreams {
		host := u.Host
		breakers[i] = breaker.New(opts.BreakerThreshold, opts.BreakerCooldown, func(from, to breaker.State) {
			log.Printf("Circuit breaker for %s: %s -> %s", host, from, to)
		})
		limits[i] = concurrency.New(maxConcurrency) // nil when 0: unlimited
	}

	t := &retryTransport{
		upstreams: upstreams,
		breakers:  breakers,
		limits:    limits,
		balancer:  balancer.NewRoundRobin(),
		budget:    retry.NewBudget(retryBudgetRatio, retryBudgetMax),
		next:      next,
	}

	if q := route.Queue; q != nil {
		t.maxWaiting = int64(q.MaxWaiting)
		t.maxWait = time.Duration(q.MaxWaitMs) * time.Millisecond
	}

	return t
}

// waitForSlot is the queue (M4.3): called when every usable upstream is
// full. It waits up to maxWait for a slot on the next upstream (in
// round-robin order) whose breaker isn't open, so waiting requests spread
// over the upstreams. Each upstream serves its waiters first come, first
// served. On success the caller holds the slot and the breaker's permission,
// exactly like after pick.
func (t *retryTransport) waitForSlot(ctx context.Context) (int, error) {
	// Bounded in size: if the queue is already full, reject at once (load
	// shedding) instead of making the wait longer for everyone.
	if t.waiting.Add(1) > t.maxWaiting {
		t.waiting.Add(-1)
		return -1, fmt.Errorf("%w: queue full", errUpstreamsAtCapacity)
	}
	defer t.waiting.Add(-1)

	i := -1
	for range t.upstreams {
		candidate := t.balancer.Next(len(t.upstreams))

		if t.breakers[candidate].State() != breaker.Open {
			i = candidate
			break
		}
	}

	if i < 0 {
		return -1, errNoHealthyUpstream
	}

	// Bounded in time: wait for a slot, the timer, or the context (client
	// left / total budget over), whichever comes first.
	if err := t.limits[i].Acquire(ctx, t.maxWait); err != nil {
		if errors.Is(err, concurrency.ErrWaitTimeout) {
			return -1, fmt.Errorf("%w: no slot within %s", errUpstreamsAtCapacity, t.maxWait)
		}
		return -1, err // context ended: the proxy answers 499 or 504
	}

	// Slot obtained; the breaker may have opened (or be mid-probe) while we
	// waited.
	if !t.breakers[i].Allow() {
		t.limits[i].Release()
		return -1, errNoHealthyUpstream
	}

	return i, nil
}

// pick returns the index of the next usable upstream in round-robin order,
// skipping full ones (no free slot) and open breakers. On success the caller
// holds a slot of that upstream and its breaker's permission, and must later
// Release the slot and Record the outcome. When none is usable it returns
// errUpstreamsAtCapacity if any was skipped for being full (overload, worth
// retrying soon), else errNoHealthyUpstream.
func (t *retryTransport) pick() (int, error) {
	anyFull := false

	for range t.upstreams {
		i := t.balancer.Next(len(t.upstreams))

		// The slot first: taking it changes nothing if we then give it back,
		// while a breaker's yes may be its one half-open probe.
		if !t.limits[i].TryAcquire() {
			anyFull = true
			continue
		}

		if !t.breakers[i].Allow() {
			t.limits[i].Release()
			continue
		}

		return i, nil
	}

	if anyFull {
		return -1, errUpstreamsAtCapacity
	}

	return -1, errNoHealthyUpstream
}

// breakerResult turns an attempt's outcome into what the breaker counts.
func breakerResult(req *http.Request, resp *http.Response, err error) breaker.Result {
	// Our side ended it (client left, total budget ran out): that says
	// nothing about the upstream's health.
	if req.Context().Err() != nil {
		return breaker.Neutral
	}

	if err != nil {
		return breaker.Failure // connection error, timeout, reset
	}

	switch resp.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return breaker.Failure // the upstream says it can't serve now
	}

	// Anything else, 4xx and 500 included: the upstream is alive and
	// answering; those are about the request, not about its health.
	return breaker.Success
}

func (t *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Every client request earns the route a fraction of a retry.
	t.budget.OnRequest()

	body, retryable, err := prepareBody(req)
	if err != nil {
		return nil, fmt.Errorf("reading request body: %w", err)
	}

	attempts := maxAttempts
	if !retryable {
		attempts = 1
	}

	hasKey := req.Header.Get("Idempotency-Key") != ""

	i, err := t.pick()

	// Everything full: wait in the queue, if this route has one. (Retries
	// don't queue: they only take a slot that is free right away.)
	if errors.Is(err, errUpstreamsAtCapacity) && t.maxWaiting > 0 {
		i, err = t.waitForSlot(req.Context())
	}

	if err != nil {
		return nil, err
	}

	for attempt := 1; ; attempt++ {
		target := t.upstreams[i]

		// A RoundTripper must not modify the request it receives, so each
		// attempt works on its own copy.
		out := req.Clone(req.Context())
		pointTo(out, target)

		if body != nil {
			out.Body = body()
		}

		resp, err := t.next.RoundTrip(out)

		// Tell this upstream's breaker how it went.
		t.breakers[i].Record(breakerResult(req, resp, err))

		// Give the slot back: now if there is no response; otherwise when
		// its body is closed (by the proxy, or by discard on a retry).
		if err != nil {
			t.limits[i].Release()
		} else {
			holdUntilClosed(resp, t.limits[i])
		}

		outcome := retry.Attempt{
			Method:            req.Method,
			HasIdempotencyKey: hasKey,
			Err:               err,
		}

		if err != nil {
			// Keep the cause (errors.Is/As still work) and add which
			// upstream failed, for the proxy's logs.
			err = fmt.Errorf("upstream %s: %w", target.Host, err)
		} else {
			outcome.StatusCode = resp.StatusCode
		}

		if attempt >= attempts {
			return resp, err
		}

		ok, reason := retry.ShouldRetry(outcome)
		if !ok {
			return resp, err
		}

		// Safe to retry, but is there budget? If many requests are failing
		// at once, retrying them all would only add load: give up instead.
		if !t.budget.TryRetry() {
			log.Printf(
				"Not retrying %s %s: retry budget exhausted (attempt %d to %s failed: %s)",
				req.Method, req.URL.Path, attempt, target.Host, reason,
			)
			return resp, err
		}

		// Next upstream for the retry, skipping full ones and open breakers.
		// If none is left, return this attempt's result as it is.
		next, pickErr := t.pick()
		if pickErr != nil {
			log.Printf(
				"Not retrying %s %s: %v (attempt %d to %s failed: %s)",
				req.Method, req.URL.Path, pickErr, attempt, target.Host, reason,
			)
			return resp, err
		}

		log.Printf(
			"Retrying %s %s: attempt %d to %s failed (%s)",
			req.Method, req.URL.Path, attempt, target.Host, reason,
		)

		if resp != nil {
			discard(resp)
		}

		if err := waitBackoff(req.Context()); err != nil {
			// Client left or total budget ran out while waiting. The
			// picked upstream was never tried: no verdict for its breaker,
			// and its slot goes back.
			t.breakers[next].Record(breaker.Neutral)
			t.limits[next].Release()
			return nil, err
		}

		i = next
	}
}

// prepareBody makes the request body sendable more than once. It returns a
// function giving a fresh body for each attempt (nil when there is no body)
// and whether retries are possible.
func prepareBody(req *http.Request) (func() io.ReadCloser, bool, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return nil, true, nil
	}

	// Read at most maxRetryBody+1 bytes: one extra byte tells us whether
	// the body is bigger than the limit.
	buf, err := io.ReadAll(io.LimitReader(req.Body, maxRetryBody+1))
	if err != nil {
		req.Body.Close()
		return nil, false, err
	}

	if len(buf) > maxRetryBody {
		// Too big to keep: send what we read followed by the rest of the
		// stream, once.
		rest := req.Body
		return func() io.ReadCloser {
			return struct {
				io.Reader
				io.Closer
			}{io.MultiReader(bytes.NewReader(buf), rest), rest}
		}, false, nil
	}

	req.Body.Close()

	return func() io.ReadCloser {
		return io.NopCloser(bytes.NewReader(buf))
	}, true, nil
}

// pointTo sends the request to target, like ProxyRequest.SetURL: scheme and
// host of the upstream, the upstream's base path (if any) before the request
// path, and an empty Host so the Host header matches the upstream.
func pointTo(out *http.Request, target *url.URL) {
	out.URL.Scheme = target.Scheme
	out.URL.Host = target.Host
	out.URL.Path = joinPath(target.Path, out.URL.Path)
	out.URL.RawPath = ""
	out.Host = ""
}

func joinPath(base, path string) string {
	if base == "" || base == "/" {
		return path
	}

	return strings.TrimSuffix(base, "/") + "/" + strings.TrimPrefix(path, "/")
}

// discard drains and closes a response we won't use, so its connection can
// go back to the pool instead of being closed.
func discard(resp *http.Response) {
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
}

// waitBackoff sleeps a random time in [retryBackoffMin, retryBackoffMax),
// but returns early with the context's error if it ends first.
func waitBackoff(ctx context.Context) error {
	wait := retryBackoffMin + rand.N(retryBackoffMax-retryBackoffMin)

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// holdUntilClosed keeps limit's slot until resp's body is closed. The
// Transport returns as soon as the status and headers arrive; the body is
// still on its way (it may be a big download or a stream) and the upstream is
// busy until it ends. So the body is wrapped: reads pass straight through,
// and Close also releases the slot.
func holdUntilClosed(resp *http.Response, limit *concurrency.Limiter) {
	if limit == nil {
		return // no limit on this route: nothing to release
	}

	release := limit.Release

	// A 101 Switching Protocols (WebSocket) body is also written to; the
	// proxy needs it to stay an io.ReadWriteCloser.
	if rwc, ok := resp.Body.(io.ReadWriteCloser); ok {
		resp.Body = &releasingReadWriteBody{ReadWriteCloser: rwc, release: release}
		return
	}

	resp.Body = &releasingBody{ReadCloser: resp.Body, release: release}
}

// releasingBody is a response body that gives its slot back when closed.
// Close may be called more than once (the proxy, discard...); sync.Once makes
// sure the slot is released exactly once: a second release would free a
// slot that now belongs to another request.
type releasingBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *releasingBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)
	return err
}

// releasingReadWriteBody is releasingBody for bodies that are also written
// to (upgraded connections).
type releasingReadWriteBody struct {
	io.ReadWriteCloser
	once    sync.Once
	release func()
}

func (b *releasingReadWriteBody) Close() error {
	err := b.ReadWriteCloser.Close()
	b.once.Do(b.release)
	return err
}
