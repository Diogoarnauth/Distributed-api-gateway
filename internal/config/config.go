// Package config loads the gateway's routing configuration from config.json.
//
// config.json says where each request should go: every route has a path
// prefix (e.g. "/api/orders") and a list of upstream servers that handle it.
// To Go, that file is just text, so Load reads it and json.Unmarshal turns it
// into Go values ([]Route) that the code can use. The struct tags
// (`json:"path"`) tell Unmarshal which JSON key fills which field. Load runs
// only once, at startup in main.go, before the server accepts any request:
// main.go calls Load, then NewGateway uses the routes to build the resolver,
// the balancers and the proxies. After that the file is never read again.
// Validate rejects a bad config at startup (fail fast), so the gateway never
// runs with broken routes.
package config

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"

	"distributed-api-gateway/internal/clientip"
)

type Config struct {
	Routes []Route `json:"routes"`

	// TrustedProxies are the proxies in front of the gateway (our load
	// balancer), as CIDRs or IPs. Only requests coming from them may tell us
	// the real client IP in X-Forwarded-For (see internal/clientip). Empty
	// means the gateway faces clients directly and the header is ignored.
	TrustedProxies []string `json:"trusted_proxies,omitempty"`
}

type Route struct {
	Path string `json:"path"`
	// StripPrefix is removed from the request path before it is sent to the
	// upstream, e.g. "/api" turns "/api/orders/1" into "/orders/1".
	// Empty means the path is forwarded unchanged.
	StripPrefix string   `json:"strip_prefix,omitempty"`
	Upstreams   []string `json:"upstreams"`

	// RateLimit limits how many requests each client (by IP) may send to
	// this route. nil (not in the JSON) means no limit.
	RateLimit *RateLimit `json:"rate_limit,omitempty"`

	// MaxConcurrency caps how many requests may be in flight at once to EACH
	// upstream of this route. 0 (not in the JSON) means no limit.
	MaxConcurrency int `json:"max_concurrency,omitempty"`

	// Queue lets requests wait briefly for a free slot when every upstream
	// is at MaxConcurrency, instead of being rejected at once. nil means no
	// queue (reject at once). Requires MaxConcurrency.
	Queue *Queue `json:"queue,omitempty"`
}

// Queue bounds the wait for a slot in both size and time: at most MaxWaiting
// requests wait, each for at most MaxWaitMs milliseconds.
type Queue struct {
	MaxWaiting int `json:"max_waiting"`
	MaxWaitMs  int `json:"max_wait_ms"`
}

// RateLimit configures a token bucket per client: the bucket holds up to
// Burst tokens and refills at RequestsPerSecond; each request takes one.
type RateLimit struct {
	RequestsPerSecond float64 `json:"requests_per_second"`
	Burst             int     `json:"burst"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading configuration: %w", err)
	}

	var cfg Config

	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing configuration: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return &cfg, nil
}

func (c *Config) Validate() error {
	if len(c.Routes) == 0 {
		return fmt.Errorf("at least one route is required")
	}

	if _, err := clientip.New(c.TrustedProxies); err != nil {
		return err
	}

	seen := make(map[string]bool)

	for _, route := range c.Routes {
		if !strings.HasPrefix(route.Path, "/") {
			return fmt.Errorf("route path must start with /: %q", route.Path)
		}

		if seen[route.Path] {
			return fmt.Errorf("duplicate route: %q", route.Path)
		}

		seen[route.Path] = true

		if err := validateStripPrefix(route); err != nil {
			return err
		}

		if route.MaxConcurrency < 0 {
			return fmt.Errorf("route %q: max_concurrency must be >= 0", route.Path)
		}

		if q := route.Queue; q != nil {
			if route.MaxConcurrency == 0 {
				return fmt.Errorf("route %q: queue needs max_concurrency (nothing to wait for without it)", route.Path)
			}

			if q.MaxWaiting < 1 || q.MaxWaitMs < 1 {
				return fmt.Errorf("route %q: queue needs max_waiting >= 1 and max_wait_ms >= 1", route.Path)
			}
		}

		if rl := route.RateLimit; rl != nil {
			if rl.RequestsPerSecond <= 0 || rl.Burst < 1 {
				return fmt.Errorf(
					"route %q: rate_limit needs requests_per_second > 0 and burst >= 1",
					route.Path,
				)
			}
		}

		if len(route.Upstreams) == 0 {
			return fmt.Errorf("route %q has no upstreams", route.Path)
		}

		for _, upstream := range route.Upstreams {
			u, err := url.Parse(upstream)
			if err != nil {
				return fmt.Errorf(
					"route %q has invalid upstream %q: %w",
					route.Path,
					upstream,
					err,
				)
			}

			if u.Scheme != "http" && u.Scheme != "https" {
				return fmt.Errorf(
					"route %q has unsupported scheme: %q",
					route.Path,
					u.Scheme,
				)
			}

			if u.Host == "" || u.Hostname() == "" {
				return fmt.Errorf(
					"route %q has upstream without host: %q",
					route.Path,
					upstream,
				)
			}

			if u.User != nil || u.Fragment != "" || u.RawQuery != "" {
				return fmt.Errorf(
					"route %q has unsupported upstream URL components: %q",
					route.Path,
					upstream,
				)
			}
		}
	}

	return nil
}

// validateStripPrefix checks that strip_prefix, when set, is a whole-segment
// prefix of the route path ("/api" fits "/api/orders", "/ap" does not), so
// stripping it always leaves a path that starts with "/".
func validateStripPrefix(route Route) error {
	prefix := route.StripPrefix

	if prefix == "" {
		return nil
	}

	if !strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") {
		return fmt.Errorf(
			"route %q: strip_prefix must start with / and not end with /: %q",
			route.Path,
			prefix,
		)
	}

	if route.Path != prefix && !strings.HasPrefix(route.Path, prefix+"/") {
		return fmt.Errorf(
			"route %q: strip_prefix %q is not a prefix of the route path",
			route.Path,
			prefix,
		)
	}

	return nil
}
