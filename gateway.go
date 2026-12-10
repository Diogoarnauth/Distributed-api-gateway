package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"distributed-api-gateway/internal/clientip"
	"distributed-api-gateway/internal/config"
	"distributed-api-gateway/internal/ratelimit"
	"distributed-api-gateway/internal/router"
)

const (
	// How often idle rate-limit buckets are swept, and how long a bucket
	// must be unused to be dropped (at least its full refill time; see
	// ratelimit.Limiter.Cleanup).
	rateLimitCleanupInterval = time.Minute
	rateLimitIdle            = time.Minute
)

// defaultRequestTimeout is the total time budget for one client request,
// counted from when it reaches the gateway. It covers every attempt to reach
// an upstream (retries), so the client never waits longer than this.
// It must be larger than the response header timeout (transport.go), the
// limit for a single attempt, or the per-attempt limit would never matter.
const defaultRequestTimeout = 15 * time.Second

// Options holds the gateway's tunable limits. main uses DefaultOptions; tests
// pass tiny values so a timeout test takes milliseconds, not 10 seconds.
type Options struct {
	// Per attempt: max wait for an upstream to start answering.
	ResponseHeaderTimeout time.Duration

	// Total budget for one client request, all attempts included.
	RequestTimeout time.Duration

	// Circuit breaker (internal/breaker), one per upstream: open after this
	// many failures in a row, then wait BreakerCooldown before letting one
	// probe request test the upstream again.
	BreakerThreshold int
	BreakerCooldown  time.Duration
}

func DefaultOptions() Options {
	return Options{
		ResponseHeaderTimeout: defaultResponseHeaderTimeout,
		RequestTimeout:        defaultRequestTimeout,
		BreakerThreshold:      5,
		BreakerCooldown:       10 * time.Second,
	}
}

type Gateway struct {
	resolver       *router.Resolver
	proxies        map[string]http.Handler // one handler per route path
	requestTimeout time.Duration

	// stop ends the background goroutines (rate-limit cleanup).
	stop context.CancelFunc
}

func NewGateway(cfg config.Config, opts Options) (*Gateway, error) {
	routes := cfg.Routes
	resolver := router.NewResolver(routes)

	// Who the client is (its IP), also behind our load balancer.
	clients, err := clientip.New(cfg.TrustedProxies)
	if err != nil {
		return nil, err
	}

	// One http.Transport for everything: one shared connection pool and the
	// same timeouts for every upstream (see transport.go).
	transport := newTransport(opts.ResponseHeaderTimeout)

	proxies := make(map[string]http.Handler)

	// Background goroutines (rate-limit cleanup) live until Close.
	ctx, stop := context.WithCancel(context.Background())

	for _, route := range routes {
		upstreams := make([]*url.URL, 0, len(route.Upstreams))

		for _, upstream := range route.Upstreams {
			target, err := url.Parse(upstream)
			if err != nil {
				stop()
				return nil, fmt.Errorf("invalid upstream %q: %w", upstream, err)
			}

			upstreams = append(upstreams, target)
		}

		// The route's retryTransport owns its upstreams, their circuit
		// breakers and its round-robin balancer, and wraps the shared
		// http.Transport.
		var handler http.Handler = newReverseProxy(newRetryTransport(upstreams, transport, opts, route), clients)

		// Routes with a rate_limit get the middleware in front of their
		// proxy, with their own limiter (one bucket per client IP).
		if rl := route.RateLimit; rl != nil {
			limiter := ratelimit.New(rl.RequestsPerSecond, rl.Burst)
			go limiter.RunCleanup(ctx, rateLimitCleanupInterval, rateLimitIdle)

			handler = rateLimitMiddleware(limiter, clients, handler)
		}

		proxies[route.Path] = handler
	}

	return &Gateway{
		resolver:       resolver,
		proxies:        proxies,
		requestTimeout: opts.RequestTimeout,
		stop:           stop,
	}, nil
}

// Close stops the gateway's background goroutines.
func (g *Gateway) Close() {
	g.stop()
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	route, found := g.resolver.Resolve(r.URL.Path)

	if !found {
		http.NotFound(w, r)
		return
	}

	// Total time budget: a child of the client's context that is canceled
	// when the client leaves (inherited) OR when the request timeout passes
	// (context.DeadlineExceeded -> the proxy answers 504). The Transport
	// watches it, so it aborts the upstream request (and any retry) when
	// either happens. cancel releases the timer if the request ends earlier.
	ctx, cancel := context.WithTimeout(r.Context(), g.requestTimeout)
	defer cancel()

	// Remove the route's strip_prefix (if any) before forwarding,
	// e.g. "/api/orders/1" -> "/orders/1" with strip_prefix "/api".
	r2 := r.Clone(ctx)
	r2.URL.Path = strings.TrimPrefix(r.URL.Path, route.StripPrefix)

	if r2.URL.Path == "" {
		r2.URL.Path = "/"
	}

	r2.URL.RawPath = ""

	// The route's handler: rate limit (if configured), then the proxy, whose
	// retryTransport picks the upstream per attempt.
	g.proxies[route.Path].ServeHTTP(w, r2)
}
