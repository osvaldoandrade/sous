package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"syscall"
	"time"
)

// ErrBlockedAddress is returned (wrapped) when tenant code tries to reach
// an address that is never reachable from a function: loopback, private,
// link-local (which includes the cloud metadata endpoint), carrier-grade
// NAT, unspecified, multicast and reserved ranges.
var ErrBlockedAddress = errors.New("egress: destination address is not allowed")

// MaxRedirects bounds how many redirects a single fetch may follow.
const MaxRedirects = 5

// The idle connections the client of functions keeps (see NewHTTPClient).
const (
	// MaxIdleConnsPerHost is how many connections to one host wait for
	// the next request. Without it, net/http keeps two, and a function that
	// sends more requests than that to one host at a time opens new
	// connections, with their TLS handshakes, for the rest every time.
	MaxIdleConnsPerHost = 16
	// MaxIdleConns bounds the idle connections to all hosts together.
	MaxIdleConns = 64
	// IdleConnTimeout is how long an idle connection is kept: less than
	// the minute after which load balancers commonly close one, so that the
	// client closes it first and a request does not go out on a connection
	// the server is closing.
	IdleConnTimeout = 30 * time.Second
)

// MaxResponseBodyBytes bounds how much of a response body the host reads
// on behalf of a function. A larger body fails the fetch instead of being
// buffered into the invoker's memory.
const MaxResponseBodyBytes = 16 << 20

// extraBlocked lists ranges that net.IP's own predicates do not cover.
var extraBlocked = mustParseCIDRs(
	"0.0.0.0/8",     // "this network"
	"100.64.0.0/10", // carrier-grade NAT (RFC 6598)
	"192.0.0.0/24",  // IETF protocol assignments
	"198.18.0.0/15", // benchmarking (RFC 2544)
	"240.0.0.0/4",   // reserved, includes limited broadcast
)

func mustParseCIDRs(cidrs ...string) []*net.IPNet {
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		_, block, err := net.ParseCIDR(c)
		if err != nil {
			panic(err)
		}
		out = append(out, block)
	}
	return out
}

// IsBlockedIP reports whether ip is an address tenant code must never
// reach. IPv4-mapped IPv6 addresses are judged by their IPv4 form.
func IsBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() || ip.IsMulticast() {
		return true
	}
	for _, block := range extraBlocked {
		if block.Contains(ip) {
			return true
		}
	}
	return false
}

// HostBlocked resolves hostname and reports whether any of its addresses
// is blocked. It is a pre-flight check that gives the function a clear
// error; the authoritative check is DialControl, which runs on the
// address the connection is actually made to. The lookup ends with ctx.
func HostBlocked(ctx context.Context, hostname string) (bool, error) {
	if ip := net.ParseIP(hostname); ip != nil {
		return IsBlockedIP(ip), nil
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip", hostname)
	if err != nil {
		return false, err
	}
	for _, ip := range ips {
		if IsBlockedIP(ip) {
			return true, nil
		}
	}
	return false, nil
}

// DialControl is a net.Dialer.Control hook. It runs after name resolution,
// on every connection the transport opens, so it also covers redirects and
// a hostname that resolves differently between the pre-flight check and
// the connection (DNS rebinding).
func DialControl(_ string, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBlockedAddress, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || IsBlockedIP(ip) {
		return fmt.Errorf("%w: %s", ErrBlockedAddress, host)
	}
	return nil
}

// NewHTTPClient builds the HTTP client used for requests made on behalf
// of tenant code. Every connection is checked by DialControl, and
// environment proxies are ignored because a proxy would hide the real
// destination from the check.
//
// The client has no timeout of its own: each request carries its deadline
// in its context, from the function's http.timeoutMs and its own deadline
// (see runtime.FetchTimeout).
//
// A runtime builds the client once and sends every request of its functions
// through it, so that a connection serves the requests after the one that
// opened it. It keeps up to MaxIdleConnsPerHost idle connections to a host,
// for a function that sends several requests to one API at a time, and
// MaxIdleConns in all.
//
// guardEnabled is consulted on each connection; nil means always enabled.
// Tests that target a loopback server return false from it.
func NewHTTPClient(guardEnabled func() bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(network, address string, c syscall.RawConn) error {
			if guardEnabled != nil && !guardEnabled() {
				return nil
			}
			return DialControl(network, address, c)
		},
	}
	return &http.Client{
		Transport: &http.Transport{
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          MaxIdleConns,
			MaxIdleConnsPerHost:   MaxIdleConnsPerHost,
			IdleConnTimeout:       IdleConnTimeout,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
		},
	}
}

// WithRedirectCheck returns a shallow copy of client that validates every
// redirect target with allowHost before following it and stops after
// MaxRedirects hops. The copy shares the transport (and its connection
// pool) with the original.
func WithRedirectCheck(client *http.Client, allowHost func(hostname string) error) *http.Client {
	c := *client
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > MaxRedirects {
			return fmt.Errorf("egress: stopped after %d redirects", MaxRedirects)
		}
		return allowHost(req.URL.Hostname())
	}
	return &c
}
