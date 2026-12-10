package main

// End-to-end tests of the gateway (M2.5 + M3.5): real fake upstreams
// (httptest.Server), a real gateway in front of them, real HTTP requests.
// These are the manual curl experiments from M2–M3, made automatic, so any
// future change that breaks routing or resilience fails `go test`.

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed-api-gateway/internal/config"
)

// Silence the gateway's logs during tests (retries, timeouts...).
func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// fastOptions: tiny limits so timeout tests take milliseconds.
var fastOptions = Options{
	ResponseHeaderTimeout: 200 * time.Millisecond,
	RequestTimeout:        2 * time.Second,
	BreakerThreshold:      5,
	BreakerCooldown:       10 * time.Second,
}

// --- fake upstreams -------------------------------------------------------

// echoUpstream answers with its name and what it received.
func echoUpstream(t *testing.T, name string) string {
	t.Helper()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%s %s %s?%s body=%s", name, r.Method, r.URL.Path, r.URL.RawQuery, body)
	}))
	t.Cleanup(up.Close)

	return up.URL
}

// statusUpstream always answers with the given status and counts hits.
func statusUpstream(t *testing.T, status int, hits *atomic.Int64) string {
	t.Helper()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(up.Close)

	return up.URL
}

// hangingUpstream never answers. It stops when the gateway gives up (its
// request context is canceled) and reports that on canceled, if given.
func hangingUpstream(t *testing.T, canceled chan<- struct{}) string {
	return countingHangingUpstream(t, canceled, nil)
}

// countingHangingUpstream is hangingUpstream that also counts hits.
func countingHangingUpstream(t *testing.T, canceled chan<- struct{}, hits *atomic.Int64) string {
	t.Helper()

	release := make(chan struct{})

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}

		select {
		case <-r.Context().Done():
			if canceled != nil {
				canceled <- struct{}{}
			}
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); up.Close() })

	return up.URL
}

// downUpstream returns an address where nothing listens (connection refused).
func downUpstream(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	return "http://" + addr
}

// --- gateway --------------------------------------------------------------

// startGateway runs the real mux + gateway on a test server.
func startGateway(t *testing.T, opts Options, routes ...config.Route) string {
	t.Helper()

	return startGatewayConfig(t, opts, config.Config{Routes: routes})
}

// startGatewayConfig is startGateway with a whole config (e.g. trusted proxies).
func startGatewayConfig(t *testing.T, opts Options, cfg config.Config) string {
	t.Helper()

	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid test config: %v", err)
	}

	gw, err := NewGateway(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.Close)

	front := httptest.NewServer(newMux(gw, cfg.Routes))
	t.Cleanup(front.Close)

	return front.URL
}

func route(path string, upstreams ...string) config.Route {
	return config.Route{Path: path, Upstreams: upstreams}
}

type result struct {
	status int
	body   string
}

func send(t *testing.T, method, url, body string, headers ...string) result {
	t.Helper()

	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()

	b, _ := io.ReadAll(resp.Body)
	return result{resp.StatusCode, string(b)}
}

// --- M2: routing ----------------------------------------------------------

func TestRoutingAndStripPrefix(t *testing.T) {
	orders := echoUpstream(t, "orders")
	users := echoUpstream(t, "users")

	gw := startGateway(t, fastOptions,
		config.Route{Path: "/api/orders", StripPrefix: "/api", Upstreams: []string{orders}},
		route("/v1/users", users), // no strip_prefix: path forwarded unchanged
	)

	tests := []struct {
		name       string
		path       string
		wantStatus int
		wantBody   string
	}{
		{"prefix stripped, query kept", "/api/orders/123?x=1", 200, "orders GET /orders/123?x=1 body="},
		{"exact route path", "/api/orders", 200, "orders GET /orders? body="},
		{"no strip_prefix", "/v1/users/42", 200, "users GET /v1/users/42? body="},
		{"segment boundary", "/api/ordersXYZ", 404, ""},
		{"unknown route", "/api/products", 404, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := send(t, "GET", gw+tt.path, "")

			if got.status != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %q)", got.status, tt.wantStatus, got.body)
			}
			if tt.wantBody != "" && got.body != tt.wantBody {
				t.Errorf("body = %q, want %q", got.body, tt.wantBody)
			}
		})
	}
}

func TestRoundRobin(t *testing.T) {
	gw := startGateway(t, fastOptions, route("/orders", echoUpstream(t, "A"), echoUpstream(t, "B")))

	var order []string
	for i := 0; i < 4; i++ {
		order = append(order, strings.Fields(send(t, "GET", gw+"/orders", "").body)[0])
	}

	if got := strings.Join(order, ","); got != "A,B,A,B" {
		t.Errorf("upstream order = %s, want A,B,A,B", got)
	}
}

func TestConcurrentRequests(t *testing.T) {
	// Many goroutines at once: catches data races (run with -race) and
	// checks the round-robin still splits traffic evenly.
	gw := startGateway(t, fastOptions, route("/orders", echoUpstream(t, "A"), echoUpstream(t, "B")))

	const requests = 100

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		counts = map[string]int{}
	)

	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			resp, err := http.Get(gw + "/orders")
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()

			b, _ := io.ReadAll(resp.Body)
			mu.Lock()
			counts[strings.Fields(string(b))[0]]++
			mu.Unlock()
		}()
	}
	wg.Wait()

	if counts["A"] != requests/2 || counts["B"] != requests/2 {
		t.Errorf("distribution = %v, want 50/50", counts)
	}
}

// --- M3.1: timeouts and errors --------------------------------------------

func TestUpstreamDownGives502(t *testing.T) {
	gw := startGateway(t, fastOptions, route("/orders", downUpstream(t)))

	if got := send(t, "GET", gw+"/orders", ""); got.status != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", got.status)
	}
}

func TestHungUpstreamGives504(t *testing.T) {
	gw := startGateway(t, fastOptions, route("/orders", hangingUpstream(t, nil)))

	start := time.Now()
	got := send(t, "GET", gw+"/orders", "")

	if got.status != http.StatusGatewayTimeout {
		t.Errorf("status = %d, want 504", got.status)
	}
	// One attempt + one retry, each cut at 200ms: well under a second.
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("took %v: the per-attempt timeout did not apply", elapsed)
	}
}

// --- M3.2: cancellation and total budget ----------------------------------

func TestRequestBudgetCutsLongRequests(t *testing.T) {
	// Per attempt 5s, but the whole request only 300ms: the budget wins.
	opts := fastOptions
	opts.ResponseHeaderTimeout = 5 * time.Second
	opts.RequestTimeout = 300 * time.Millisecond
	gw := startGateway(t, opts, route("/orders", hangingUpstream(t, nil)))

	start := time.Now()
	got := send(t, "GET", gw+"/orders", "")

	if got.status != http.StatusGatewayTimeout {
		t.Errorf("status = %d, want 504", got.status)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("took %v, want about 300ms", elapsed)
	}
}

func TestClientCancelReachesUpstream(t *testing.T) {
	canceled := make(chan struct{}, 1)
	gw := startGateway(t, fastOptions, route("/orders", hangingUpstream(t, canceled)))

	// Client gives up after 50ms, long before the gateway's own timeouts.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, "GET", gw+"/orders", nil)
	if _, err := http.DefaultClient.Do(req); err == nil {
		t.Fatal("expected the client request to be canceled")
	}

	// The cancellation must travel client -> gateway -> upstream.
	select {
	case <-canceled:
	case <-time.After(150 * time.Millisecond):
		t.Fatal("upstream was not told the client left")
	}
}

// --- M3.3: safe retries ---------------------------------------------------

func TestRetries(t *testing.T) {
	// Every case: first upstream fails, second is healthy. Round-robin starts
	// at the first one, so each request hits the failing upstream first.
	tests := []struct {
		name       string
		failing    func(t *testing.T) string
		method     string
		headers    []string
		wantStatus int
		wantBody   string
	}{
		{
			name:       "refused GET is retried",
			failing:    downUpstream,
			method:     "GET",
			wantStatus: 200, wantBody: "ok GET /orders? body=",
		},
		{
			name:       "refused POST is retried with its body",
			failing:    downUpstream,
			method:     "POST",
			wantStatus: 200, wantBody: "ok POST /orders? body=hello",
		},
		{
			name:       "503 GET is retried",
			failing:    func(t *testing.T) string { return statusUpstream(t, 503, nil) },
			method:     "GET",
			wantStatus: 200, wantBody: "ok GET /orders? body=",
		},
		{
			name:       "503 POST is NOT retried",
			failing:    func(t *testing.T) string { return statusUpstream(t, 503, nil) },
			method:     "POST",
			wantStatus: 503,
		},
		{
			name:       "503 POST with Idempotency-Key is retried",
			failing:    func(t *testing.T) string { return statusUpstream(t, 503, nil) },
			method:     "POST",
			headers:    []string{"Idempotency-Key", "k1"},
			wantStatus: 200, wantBody: "ok POST /orders? body=hello",
		},
		{
			name:       "timeout GET is retried",
			failing:    func(t *testing.T) string { return hangingUpstream(t, nil) },
			method:     "GET",
			wantStatus: 200, wantBody: "ok GET /orders? body=",
		},
		{
			name:       "timeout POST is NOT retried (it may have been processed)",
			failing:    func(t *testing.T) string { return hangingUpstream(t, nil) },
			method:     "POST",
			wantStatus: 504,
		},
		{
			name:       "500 is NOT retried",
			failing:    func(t *testing.T) string { return statusUpstream(t, 500, nil) },
			method:     "GET",
			wantStatus: 500,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Fresh gateway per case, so the round-robin starts over.
			gw := startGateway(t, fastOptions, route("/orders", tt.failing(t), echoUpstream(t, "ok")))

			body := ""
			if tt.method == "POST" {
				body = "hello"
			}

			got := send(t, tt.method, gw+"/orders", body, tt.headers...)

			if got.status != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body %q)", got.status, tt.wantStatus, got.body)
			}
			if tt.wantBody != "" && got.body != tt.wantBody {
				t.Errorf("body = %q, want %q", got.body, tt.wantBody)
			}
		})
	}
}

func TestRetryBudgetLimitsRetries(t *testing.T) {
	// One upstream, always 503: every GET wants a retry. The budget allows
	// 10 saved-up retries plus 1 per 10 requests: 40 requests -> 13 retries,
	// so the upstream sees 53 hits instead of 80.
	// The circuit breaker would cut this short, so it is disabled here to
	// look at the budget alone.
	opts := fastOptions
	opts.BreakerThreshold = 1_000_000

	var hits atomic.Int64
	gw := startGateway(t, opts, route("/orders", statusUpstream(t, 503, &hits)))

	for i := 0; i < 40; i++ {
		send(t, "GET", gw+"/orders", "")
	}

	if got := hits.Load(); got != 53 {
		t.Errorf("upstream hits = %d, want 53 (40 requests + 13 retries)", got)
	}
}

// --- M3 extension: circuit breaker ------------------------------------------

func TestBreakerSkipsBrokenUpstream(t *testing.T) {
	// One hung upstream, one healthy. Each failure costs 200ms (the
	// per-attempt timeout) until 5 failures in a row open the breaker; from
	// then on the hung upstream is skipped and requests are fast.
	var hungHits atomic.Int64
	gw := startGateway(t, fastOptions,
		route("/orders", countingHangingUpstream(t, nil, &hungHits), echoUpstream(t, "ok")))

	for i := 0; i < 5; i++ {
		if got := send(t, "GET", gw+"/orders", ""); got.status != 200 {
			t.Fatalf("request %d: status = %d, want 200 (retried on the healthy one)", i+1, got.status)
		}
	}

	for i := 0; i < 10; i++ {
		start := time.Now()
		got := send(t, "GET", gw+"/orders", "")

		if got.status != 200 {
			t.Fatalf("status = %d, want 200", got.status)
		}
		if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
			t.Fatalf("took %v: the open breaker should skip the hung upstream", elapsed)
		}
	}

	if got := hungHits.Load(); got != 5 {
		t.Errorf("hung upstream got %d requests, want 5 (then skipped)", got)
	}
}

func TestBreakerAllOpenThenRecovers(t *testing.T) {
	opts := fastOptions
	opts.BreakerThreshold = 2
	opts.BreakerCooldown = 100 * time.Millisecond

	var broken atomic.Bool
	broken.Store(true)

	var hits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if broken.Load() {
			http.Error(w, "broken", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, "ok")
	}))
	t.Cleanup(up.Close)

	gw := startGateway(t, opts, route("/orders", up.URL))

	// Attempt + retry both fail: 2 failures in a row open the breaker.
	if got := send(t, "GET", gw+"/orders", ""); got.body != "broken\n" {
		t.Fatalf("first request: body = %q, want the upstream's own 503", got.body)
	}

	// Breaker open: 503 from the gateway itself, upstream not even tried.
	before := hits.Load()
	got := send(t, "GET", gw+"/orders", "")
	if got.status != 503 || got.body != "No healthy upstream\n" {
		t.Fatalf("got %d %q, want 503 \"No healthy upstream\"", got.status, got.body)
	}
	if hits.Load() != before {
		t.Fatal("open breaker must not send requests to the upstream")
	}

	// The upstream recovers; after the cooldown one probe tests it, it
	// works, and traffic flows again.
	broken.Store(false)
	time.Sleep(150 * time.Millisecond)

	for i := 0; i < 3; i++ {
		if got := send(t, "GET", gw+"/orders", ""); got.status != 200 {
			t.Fatalf("after recovery: status = %d, want 200", got.status)
		}
	}
}

// --- M4.1: rate limiting ----------------------------------------------------

func TestRateLimit(t *testing.T) {
	var limitedHits, freeHits atomic.Int64

	gw := startGateway(t, fastOptions,
		config.Route{
			Path:      "/limited",
			Upstreams: []string{statusUpstream(t, 200, &limitedHits)},
			RateLimit: &config.RateLimit{RequestsPerSecond: 1, Burst: 3},
		},
		route("/free", statusUpstream(t, 200, &freeHits)),
	)

	// Burst of 3, then rejected (1 token/s won't refill within the test).
	var statuses []int
	var retryAfter string

	for i := 0; i < 5; i++ {
		resp, err := http.Get(gw + "/limited")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()

		statuses = append(statuses, resp.StatusCode)
		if resp.StatusCode == http.StatusTooManyRequests {
			retryAfter = resp.Header.Get("Retry-After")
		}
	}

	if fmt.Sprint(statuses) != "[200 200 200 429 429]" {
		t.Errorf("statuses = %v, want [200 200 200 429 429]", statuses)
	}
	if retryAfter != "1" {
		t.Errorf("Retry-After = %q, want \"1\"", retryAfter)
	}
	if limitedHits.Load() != 3 {
		t.Errorf("upstream got %d requests, want 3: rejected ones must not reach it", limitedHits.Load())
	}

	// A route without rate_limit is not affected.
	for i := 0; i < 10; i++ {
		if got := send(t, "GET", gw+"/free", ""); got.status != 200 {
			t.Fatalf("unlimited route: status = %d, want 200", got.status)
		}
	}
}

// --- M4.2: concurrency limit ------------------------------------------------

// slowBodyUpstream sends status + headers at once, then holds the body until
// release is closed. hits counts requests that reached it.
func slowBodyUpstream(t *testing.T, release <-chan struct{}, hits *atomic.Int64) string {
	t.Helper()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() // headers reach the gateway now...
		<-release                // ...the body only later
		fmt.Fprint(w, "done")
	}))
	t.Cleanup(up.Close)

	return up.URL
}

// holdRequest starts a GET that returns once the headers arrive and keeps
// reading the body in the background; the returned WaitGroup is done when
// the body has been fully read.
func holdRequest(t *testing.T, url string) *sync.WaitGroup {
	t.Helper()

	headers := make(chan struct{})
	var done sync.WaitGroup
	done.Add(1)

	go func() {
		defer done.Done()

		resp, err := http.Get(url)
		if err != nil {
			t.Error(err)
			close(headers)
			return
		}
		close(headers)

		io.ReadAll(resp.Body)
		resp.Body.Close()
	}()

	<-headers
	return &done
}

func TestConcurrencyLimitHoldsSlotUntilBodyEnds(t *testing.T) {
	release := make(chan struct{})
	var hits atomic.Int64

	gw := startGateway(t, fastOptions, config.Route{
		Path:           "/download",
		Upstreams:      []string{slowBodyUpstream(t, release, &hits)},
		MaxConcurrency: 2,
	})

	// Two requests whose headers already arrived but whose bodies are still
	// streaming: both slots must still be taken.
	first := holdRequest(t, gw+"/download")
	second := holdRequest(t, gw+"/download")

	resp, err := http.Get(gw + "/download")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable || string(body) != "Upstream at capacity\n" {
		t.Fatalf("3rd request: got %d %q, want 503 \"Upstream at capacity\"", resp.StatusCode, body)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q, want \"1\"", resp.Header.Get("Retry-After"))
	}
	if hits.Load() != 2 {
		t.Errorf("upstream got %d requests, want 2: the rejected one must not reach it", hits.Load())
	}

	// Bodies finish -> slots are released -> new requests get through.
	close(release)
	first.Wait()
	second.Wait()

	if got := send(t, "GET", gw+"/download", ""); got.status != 200 || got.body != "done" {
		t.Fatalf("after the bodies ended: got %d %q, want 200 \"done\"", got.status, got.body)
	}
}

func TestFullUpstreamIsSkipped(t *testing.T) {
	release := make(chan struct{})
	var slowHits atomic.Int64

	gw := startGateway(t, fastOptions, config.Route{
		Path:           "/orders",
		Upstreams:      []string{slowBodyUpstream(t, release, &slowHits), echoUpstream(t, "B")},
		MaxConcurrency: 1,
	})

	// Request 1 takes the slow upstream's only slot and keeps it.
	held := holdRequest(t, gw+"/orders")

	// At the end: let its body finish, THEN wait for it (in this order:
	// waiting first would wait forever).
	defer func() {
		close(release)
		held.Wait()
	}()

	// Request 2: round-robin points to B anyway.
	// Request 3: round-robin points to the slow one, which is full -> skipped -> B.
	for i := 2; i <= 3; i++ {
		got := send(t, "GET", gw+"/orders", "")
		if got.status != 200 || !strings.HasPrefix(got.body, "B ") {
			t.Fatalf("request %d: got %d %q, want 200 from B", i, got.status, got.body)
		}
	}

	if slowHits.Load() != 1 {
		t.Errorf("full upstream got %d requests, want 1", slowHits.Load())
	}
}

// queuedRoute is one slow upstream with a single slot and a queue in front.
func queuedRoute(upstream string, maxWaiting, maxWaitMs int) config.Route {
	return config.Route{
		Path:           "/orders",
		Upstreams:      []string{upstream},
		MaxConcurrency: 1,
		Queue:          &config.Queue{MaxWaiting: maxWaiting, MaxWaitMs: maxWaitMs},
	}
}

func TestQueueWaitsThenSheds(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	releaseAll := func() { once.Do(func() { close(release) }) }
	var hits atomic.Int64

	gw := startGateway(t, fastOptions, queuedRoute(slowBodyUpstream(t, release, &hits), 1, 1500))

	// A takes the only slot and keeps it until release.
	held := holdRequest(t, gw+"/orders")
	defer func() {
		releaseAll()
		held.Wait()
	}()

	// B finds the upstream full and waits in the queue (its only place).
	type answer struct {
		status int
		body   string
		err    error
	}
	queued := make(chan answer, 1)
	go func() {
		resp, err := http.Get(gw + "/orders")
		if err != nil {
			queued <- answer{err: err}
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		queued <- answer{resp.StatusCode, string(body), err}
	}()
	time.Sleep(100 * time.Millisecond) // let B reach the queue

	// C: slot taken AND queue full -> rejected at once (load shedding).
	start := time.Now()
	resp, err := http.Get(gw + "/orders")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("C: got %d (Retry-After %q), want 503 with Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if waited := time.Since(start); waited > 500*time.Millisecond {
		t.Errorf("C waited %s, want an immediate rejection", waited)
	}

	// A finishes -> its slot goes to B, which gets a normal answer.
	releaseAll()
	select {
	case got := <-queued:
		if got.err != nil || got.status != 200 || got.body != "done" {
			t.Fatalf("B: got %d %q (%v), want 200 \"done\"", got.status, got.body, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("B never got the freed slot")
	}

	if hits.Load() != 2 {
		t.Errorf("upstream got %d requests, want 2 (A and B; C never reached it)", hits.Load())
	}
}

func TestQueueWaitIsBoundedInTime(t *testing.T) {
	release := make(chan struct{})
	var hits atomic.Int64

	gw := startGateway(t, fastOptions, queuedRoute(slowBodyUpstream(t, release, &hits), 10, 100))

	held := holdRequest(t, gw+"/orders")
	defer func() {
		close(release)
		held.Wait()
	}()

	// Room in the queue, but the slot never frees: give up after max_wait_ms.
	start := time.Now()
	got := send(t, "GET", gw+"/orders", "")
	waited := time.Since(start)

	if got.status != http.StatusServiceUnavailable {
		t.Fatalf("got %d %q, want 503", got.status, got.body)
	}
	if waited < 90*time.Millisecond || waited > time.Second {
		t.Errorf("waited %s, want about 100ms", waited)
	}
	if hits.Load() != 1 {
		t.Errorf("upstream got %d requests, want 1", hits.Load())
	}
}

// --- M5.1: client IP behind a load balancer ---------------------------------

// xffUpstream answers with the X-Forwarded-For header it received.
func xffUpstream(t *testing.T) string {
	t.Helper()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Header.Get("X-Forwarded-For"))
	}))
	t.Cleanup(up.Close)

	return up.URL
}

func limitedRoute(upstream string) config.Route {
	return config.Route{
		Path:      "/orders",
		Upstreams: []string{upstream},
		RateLimit: &config.RateLimit{RequestsPerSecond: 1, Burst: 1}, // 1 request each
	}
}

// The test client connects from 127.0.0.1, so trusting 127.0.0.1 makes it
// play the load balancer: X-Forwarded-For says which client it forwards.
func TestRateLimitBehindLoadBalancer(t *testing.T) {
	gw := startGatewayConfig(t, fastOptions, config.Config{
		Routes:         []config.Route{limitedRoute(xffUpstream(t))},
		TrustedProxies: []string{"127.0.0.1"},
	})

	steps := []struct {
		name, xff string
		want      int
	}{
		{"client A", "203.0.113.1", 200},
		{"client A again: its bucket is empty", "203.0.113.1", 429},
		{"client B has its own bucket", "203.0.113.2", 200},
		{"client A faking the left part is still A", "9.9.9.9, 203.0.113.1", 429},
	}

	for _, s := range steps {
		if got := send(t, "GET", gw+"/orders", "", "X-Forwarded-For", s.xff); got.status != s.want {
			t.Errorf("%s: got %d, want %d", s.name, got.status, s.want)
		}
	}

	// The upstream gets the whole chain: the client, then the hop that
	// connected to the gateway.
	gw2 := startGatewayConfig(t, fastOptions, config.Config{
		Routes:         []config.Route{route("/orders", xffUpstream(t))},
		TrustedProxies: []string{"127.0.0.1"},
	})
	if got := send(t, "GET", gw2+"/orders", "", "X-Forwarded-For", "203.0.113.2"); got.body != "203.0.113.2, 127.0.0.1" {
		t.Errorf("upstream saw X-Forwarded-For %q, want \"203.0.113.2, 127.0.0.1\"", got.body)
	}
}

// Without trusted_proxies the header is ignored: changing it on every request
// doesn't get a client a new bucket, and it doesn't reach the upstream.
func TestFakeForwardedForIsIgnored(t *testing.T) {
	gw := startGateway(t, fastOptions, limitedRoute(xffUpstream(t)))

	first := send(t, "GET", gw+"/orders", "", "X-Forwarded-For", "1.1.1.1")
	if first.status != 200 || first.body != "127.0.0.1" {
		t.Fatalf("first: got %d %q, want 200 with X-Forwarded-For \"127.0.0.1\" only", first.status, first.body)
	}

	if got := send(t, "GET", gw+"/orders", "", "X-Forwarded-For", "2.2.2.2"); got.status != 429 {
		t.Errorf("fake new IP: got %d, want 429 (same client, same bucket)", got.status)
	}
}
