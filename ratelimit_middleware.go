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
	"net"
	"net/http"
	"strconv"

	"distributed-api-gateway/internal/ratelimit"
)

func rateLimitMiddleware(limiter *ratelimit.Limiter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ok, wait := limiter.Allow(clientIP(r))

		if !ok {
			w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(wait)))
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// clientIP identifies the client by the IP of its TCP connection
// (r.RemoteAddr, "ip:port"). Never by X-Forwarded-For: that header is text
// the client writes, so an abuser could send a different fake IP on every
// request and never be limited. (Behind our own load balancer in M5, we'll
// need to trust the X-Forwarded-For that IT writes, and only that.)
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}

	return host
}
