// ratelimit_middleware.go: rejects clients that send too many requests.
//
// A middleware is an http.Handler that wraps another one: it gets the
// request first, checks something, and either answers by itself or passes
// the request on with next.ServeHTTP. Here it sits in front of a route's
// proxy:
//
//	http.Server -> mux -> Gateway (resolves the route) -> [rate limit] -> proxy -> upstream
//
// It runs after the route is resolved (limits are per route) but before the
// proxy, so a rejected request costs almost nothing: no upstream, no
// connection, no retry. A rejected client gets 429 Too Many Requests and a
// Retry-After header saying when to try again.

package main

import (
	"net/http"
	"strconv"

	"distributed-api-gateway/internal/clientip"
	"distributed-api-gateway/internal/ratelimit"
)

// The client is identified by its IP (clients.ClientIP): the TCP
// connection's IP, or, behind our own load balancer (trusted_proxies), the
// IP the load balancer wrote in X-Forwarded-For. Never a header the client
// could fake to dodge the limit (see internal/clientip).
func rateLimitMiddleware(limiter *ratelimit.Limiter, clients *clientip.Resolver, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ok, wait := limiter.Allow(clients.ClientIP(r))

		if !ok {
			w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(wait)))
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}
