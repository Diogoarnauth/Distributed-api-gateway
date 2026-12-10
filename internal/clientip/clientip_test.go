package clientip

import (
	"net/http/httptest"
	"testing"
)

// nginx is our load balancer in these tests; 172.18.0.0/16 is its network.
const lbNet = "172.18.0.0/16"

func TestClientIP(t *testing.T) {
	tests := []struct {
		name    string
		trusted []string
		remote  string
		xff     []string // X-Forwarded-For lines
		want    string
	}{
		{
			name:   "no trusted proxies: always RemoteAddr",
			remote: "203.0.113.7:5000",
			want:   "203.0.113.7",
		},
		{
			name:   "no trusted proxies: X-Forwarded-For is ignored",
			remote: "203.0.113.7:5000",
			xff:    []string{"1.2.3.4"},
			want:   "203.0.113.7",
		},
		{
			name:    "direct client faking the header is not believed",
			trusted: []string{lbNet},
			remote:  "203.0.113.7:5000", // not our load balancer
			xff:     []string{"1.2.3.4"},
			want:    "203.0.113.7",
		},
		{
			name:    "through the load balancer: the IP it saw",
			trusted: []string{lbNet},
			remote:  "172.18.0.5:40000",
			xff:     []string{"203.0.113.7"},
			want:    "203.0.113.7",
		},
		{
			name:    "through the load balancer, client faked the left part",
			trusted: []string{lbNet},
			remote:  "172.18.0.5:40000",
			xff:     []string{"1.2.3.4, 203.0.113.7"},
			want:    "203.0.113.7",
		},
		{
			name:    "two trusted proxies in a row are skipped",
			trusted: []string{lbNet, "10.0.0.0/8"},
			remote:  "172.18.0.5:40000",
			xff:     []string{"1.2.3.4, 203.0.113.7, 10.1.2.3"},
			want:    "203.0.113.7",
		},
		{
			name:    "header sent as several lines",
			trusted: []string{lbNet},
			remote:  "172.18.0.5:40000",
			xff:     []string{"1.2.3.4", "203.0.113.7"},
			want:    "203.0.113.7",
		},
		{
			name:    "from the load balancer without the header: the load balancer",
			trusted: []string{lbNet},
			remote:  "172.18.0.5:40000",
			want:    "172.18.0.5",
		},
		{
			name:    "garbage in the chain stops the walk",
			trusted: []string{lbNet},
			remote:  "172.18.0.5:40000",
			xff:     []string{"203.0.113.7, not-an-ip"},
			want:    "172.18.0.5",
		},
		{
			name:    "single trusted IP (no /)",
			trusted: []string{"172.18.0.5"},
			remote:  "172.18.0.5:40000",
			xff:     []string{"203.0.113.7"},
			want:    "203.0.113.7",
		},
		{
			name:    "IPv6 client",
			trusted: []string{lbNet},
			remote:  "172.18.0.5:40000",
			xff:     []string{"2001:db8::1"},
			want:    "2001:db8::1",
		},
		{
			name:    "IPv4-mapped IPv6 RemoteAddr counts as the IPv4",
			trusted: []string{lbNet},
			remote:  "[::ffff:172.18.0.5]:40000",
			xff:     []string{"203.0.113.7"},
			want:    "203.0.113.7",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := New(tt.trusted)
			if err != nil {
				t.Fatal(err)
			}

			req := httptest.NewRequest("GET", "/", nil)
			req.RemoteAddr = tt.remote
			for _, line := range tt.xff {
				req.Header.Add("X-Forwarded-For", line)
			}

			if got := r.ClientIP(req); got != tt.want {
				t.Errorf("ClientIP = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNilResolverTrustsNobody(t *testing.T) {
	var r *Resolver

	req := httptest.NewRequest("GET", "/", nil)
	req.RemoteAddr = "172.18.0.5:40000"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")

	if got := r.ClientIP(req); got != "172.18.0.5" {
		t.Errorf("ClientIP = %q, want RemoteAddr", got)
	}
}

func TestNewRejectsBadEntries(t *testing.T) {
	for _, bad := range []string{"nginx", "172.18.0.0/99", "1.2.3"} {
		if _, err := New([]string{bad}); err == nil {
			t.Errorf("New(%q): want an error", bad)
		}
	}
}
