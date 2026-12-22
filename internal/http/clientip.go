package http

import (
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// clientIP returns the canonical IP address used for per-IP rate limiting.
// Forwarded headers are honored only when the direct peer is inside an
// explicitly configured trusted proxy network. Malformed forwarding headers
// never become bucket keys: the peer address is used instead.
func (s *Server) clientIP(r *http.Request) string {
	peer, ok := parsePeerIP(r.RemoteAddr)
	if !ok {
		return "unknown"
	}
	if !s.isTrustedProxy(peer) {
		return peer.String()
	}

	if values := r.Header.Values("X-Forwarded-For"); len(values) > 0 {
		hops, ok := parseForwardedFor(values)
		if !ok {
			return peer.String()
		}
		// Right-to-left: skip trusted proxies and take the first untrusted
		// hop, which is the address the outermost trusted proxy observed.
		for i := len(hops) - 1; i >= 0; i-- {
			if !s.isTrustedProxy(hops[i]) {
				return hops[i].String()
			}
		}
		// Every hop is trusted; use the leftmost recorded address.
		return hops[0].String()
	}

	if real := r.Header.Get("X-Real-IP"); real != "" {
		addr, ok := parseIPToken(real)
		if !ok {
			return peer.String()
		}
		return addr.String()
	}

	return peer.String()
}

func (s *Server) isTrustedProxy(addr netip.Addr) bool {
	for _, prefix := range s.trustedProxies {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func parsePeerIP(remoteAddr string) (netip.Addr, bool) {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	return parseIPToken(host)
}

func parseIPToken(raw string) (netip.Addr, bool) {
	token := strings.TrimSpace(raw)
	if token == "" {
		return netip.Addr{}, false
	}
	addr, err := netip.ParseAddr(token)
	if err != nil || addr.Zone() != "" {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func parseForwardedFor(values []string) ([]netip.Addr, bool) {
	var hops []netip.Addr
	for _, value := range values {
		for _, part := range strings.Split(value, ",") {
			addr, ok := parseIPToken(part)
			if !ok {
				return nil, false
			}
			hops = append(hops, addr)
		}
	}
	if len(hops) == 0 {
		return nil, false
	}
	return hops, true
}
