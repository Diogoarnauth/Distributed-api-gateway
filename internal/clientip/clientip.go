// Package clientip finds the real client IP of a request, also when the
// gateway runs behind a load balancer (M5).
//
// Behind a load balancer, the TCP connection to the gateway comes from the
// load balancer, so r.RemoteAddr is ITS IP for every client. The load
// balancer writes the real client IP into X-Forwarded-For instead. But that
// header is just text: a client talking to us directly (or through the load
// balancer) can write anything in it. So:
//
//   - The header is only believed if the connection comes from a TRUSTED
//     proxy (our load balancer, listed in trusted_proxies). Otherwise the
//     client is simply RemoteAddr, exactly as before.
//
//   - Each proxy APPENDS the IP it saw, so the header is a chain:
//
//     X-Forwarded-For: <whatever the client wrote>, <client IP seen by nginx>
//
//     Only the right end was written by proxies we trust. We read from the
//     right, skip our own proxies, and the first IP that is not ours is the
//     client. Anything further left was written by the client and is ignored,
//     so faking the header changes nothing.
package clientip

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// Resolver knows which proxies are trusted. The zero value (and nil) trusts
// none: the client is always RemoteAddr.
type Resolver struct {
	trusted []netip.Prefix
}

// New parses the trusted proxies: CIDR ranges ("172.16.0.0/12") or single
// IPs ("10.0.0.5").
func New(trusted []string) (*Resolver, error) {
	r := &Resolver{}

	for _, s := range trusted {
		prefix, err := parsePrefix(s)
		if err != nil {
			return nil, err
		}
		r.trusted = append(r.trusted, prefix)
	}

	return r, nil
}

func parsePrefix(s string) (netip.Prefix, error) {
	if strings.Contains(s, "/") {
		prefix, err := netip.ParsePrefix(s)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("trusted proxy %q: %w", s, err)
		}
		return prefix.Masked(), nil
	}

	addr, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("trusted proxy %q: %w", s, err)
	}
	addr = addr.Unmap()
	return netip.PrefixFrom(addr, addr.BitLen()), nil // a single IP: /32 or /128
}

// IsTrustedPeer reports whether the request came straight from a trusted
// proxy (i.e. its X-Forwarded-For may be believed).
func (r *Resolver) IsTrustedPeer(req *http.Request) bool {
	addr, ok := remoteAddr(req)
	return ok && r.isTrusted(addr)
}

// ClientIP returns the IP of the client that made the request.
func (r *Resolver) ClientIP(req *http.Request) string {
	peer, ok := remoteAddr(req)
	if !ok {
		return req.RemoteAddr // not an ip:port; use it as is
	}

	// Not from our load balancer: whoever connected IS the client. Any
	// X-Forwarded-For it sent is ignored.
	if !r.isTrusted(peer) {
		return peer.String()
	}

	// From our load balancer: walk the chain from the right (the newest hop).
	client := peer
	hops := forwardedFor(req)

	for i := len(hops) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(hops[i])
		if err != nil {
			// Garbage in the chain: stop and keep the last good hop (the
			// trusted proxy in front of it vouches for nothing beyond).
			break
		}

		client = addr.Unmap()
		if !r.isTrusted(client) {
			break // the first IP that isn't one of our proxies: the client
		}
	}

	return client.String()
}

func (r *Resolver) isTrusted(addr netip.Addr) bool {
	if r == nil {
		return false
	}

	for _, prefix := range r.trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func remoteAddr(req *http.Request) (netip.Addr, bool) {
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		return netip.Addr{}, false
	}

	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true // "::ffff:1.2.3.4" -> "1.2.3.4"
}

// forwardedFor joins every X-Forwarded-For line (a request may carry the
// header more than once) into one list of hops, oldest first.
func forwardedFor(req *http.Request) []string {
	var hops []string
	for _, line := range req.Header.Values("X-Forwarded-For") {
		for _, hop := range strings.Split(line, ",") {
			if hop = strings.TrimSpace(hop); hop != "" {
				hops = append(hops, hop)
			}
		}
	}
	return hops
}
