package http

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestClientIPTrustedProxyHandling(t *testing.T) {
	trusted := []netip.Prefix{
		netip.MustParsePrefix("10.0.0.0/8"),
		netip.MustParsePrefix("2001:db8::/32"),
	}
	newReq := func(remote string, headers map[string][]string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		req.RemoteAddr = remote
		for key, values := range headers {
			for _, value := range values {
				req.Header.Add(key, value)
			}
		}
		return req
	}

	tests := []struct {
		name    string
		proxies []netip.Prefix
		remote  string
		headers map[string][]string
		wantIP  string
	}{
		{
			name:    "missing proxy config ignores forwarded headers",
			remote:  "203.0.113.10:4321",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.1"}, "X-Real-IP": {"198.51.100.2"}},
			wantIP:  "203.0.113.10",
		},
		{
			name:    "direct client cannot spoof",
			proxies: trusted,
			remote:  "203.0.113.10:4321",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.1"}, "X-Real-IP": {"198.51.100.2"}},
			wantIP:  "203.0.113.10",
		},
		{
			name:    "trusted proxy single hop",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.20"}},
			wantIP:  "198.51.100.20",
		},
		{
			name:    "trusted proxy multiple hops",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"203.0.113.9, 198.51.100.7, 10.0.0.5"}},
			wantIP:  "198.51.100.7",
		},
		{
			name:    "client supplied prefix is not trusted",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"192.0.2.99, 198.51.100.7"}},
			wantIP:  "198.51.100.7",
		},
		{
			name:    "all hops trusted uses leftmost",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"10.1.0.5, 10.2.0.6"}},
			wantIP:  "10.1.0.5",
		},
		{
			name:    "multiple header lines",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"203.0.113.9", "198.51.100.7"}},
			wantIP:  "198.51.100.7",
		},
		{
			name:    "ipv6 direct",
			proxies: trusted,
			remote:  "[2001:db9::10]:443",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.1"}},
			wantIP:  "2001:db9::10",
		},
		{
			name:    "ipv6 trusted proxy and client",
			proxies: trusted,
			remote:  "[2001:db8::2]:443",
			headers: map[string][]string{"X-Forwarded-For": {"2001:db9::20"}},
			wantIP:  "2001:db9::20",
		},
		{
			name:    "malformed forwarded ignores header",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.7, not-an-ip"}, "X-Real-IP": {"198.51.100.8"}},
			wantIP:  "10.0.0.2",
		},
		{
			name:    "empty forwarded hop is malformed",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.7,"}},
			wantIP:  "10.0.0.2",
		},
		{
			name:    "real ip accepted only from trusted proxy",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Real-IP": {"198.51.100.30"}},
			wantIP:  "198.51.100.30",
		},
		{
			name:    "malformed real ip falls back to peer",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Real-IP": {"198.51.100.30, 10.0.0.1"}},
			wantIP:  "10.0.0.2",
		},
		{
			name:    "untrusted real ip ignored",
			proxies: trusted,
			remote:  "203.0.113.10:443",
			headers: map[string][]string{"X-Real-IP": {"198.51.100.30"}},
			wantIP:  "203.0.113.10",
		},
		{
			name:    "malformed remote address is bounded",
			proxies: trusted,
			remote:  "not-an-address",
			headers: map[string][]string{"X-Forwarded-For": {"198.51.100.1"}},
			wantIP:  "unknown",
		},
		{
			name:    "mapped ipv4 is canonicalized",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"::ffff:198.51.100.9"}},
			wantIP:  "198.51.100.9",
		},
		{
			name:    "zone identifier is rejected",
			proxies: trusted,
			remote:  "10.0.0.2:443",
			headers: map[string][]string{"X-Forwarded-For": {"fe80::1%eth0"}},
			wantIP:  "10.0.0.2",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{}, WithTrustedProxies(tc.proxies))
			req := newReq(tc.remote, tc.headers)
			if got := srv.clientIP(req); got != tc.wantIP {
				t.Fatalf("clientIP = %q, want %q", got, tc.wantIP)
			}
		})
	}
}

func TestRateLimitCannotBeBypassedBySpoofedForwardedHeaders(t *testing.T) {
	limiter := &fakeLimiter{}
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{},
		WithAuth(multiAuthenticator{}, ""),
		WithRateLimiter(limiter, 1, time.Minute),
	)
	do := func(remote, forwarded string) int {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		req.Header.Set("Authorization", "Bearer bad")
		req.Header.Set("X-Forwarded-For", forwarded)
		req.RemoteAddr = remote
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Code
	}

	if code := do("203.0.113.50:1000", "198.51.100.1"); code != http.StatusUnauthorized {
		t.Fatalf("first direct request = %d, want 401", code)
	}
	if code := do("203.0.113.50:1000", "198.51.100.2"); code != http.StatusTooManyRequests {
		t.Fatalf("spoofed second direct request = %d, want 429", code)
	}

	trustedLimiter := &fakeLimiter{}
	proxied := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{},
		WithAuth(multiAuthenticator{}, ""),
		WithRateLimiter(trustedLimiter, 1, time.Minute),
		WithTrustedProxies([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}),
	)
	doProxy := func(forwarded string) int {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		req.Header.Set("Authorization", "Bearer bad")
		req.Header.Set("X-Forwarded-For", forwarded)
		req.RemoteAddr = "10.0.0.2:1000"
		rec := httptest.NewRecorder()
		proxied.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := doProxy("198.51.100.1"); code != http.StatusUnauthorized {
		t.Fatalf("first proxied client = %d, want 401", code)
	}
	if code := doProxy("198.51.100.2"); code != http.StatusUnauthorized {
		t.Fatalf("different proxied client = %d, want 401", code)
	}
	if code := doProxy("198.51.100.1"); code != http.StatusTooManyRequests {
		t.Fatalf("repeat proxied client = %d, want 429", code)
	}
}
