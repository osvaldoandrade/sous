package egress

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIsBlockedIP(t *testing.T) {
	blocked := []string{
		"127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1",
		"169.254.169.254", // cloud metadata
		"100.64.0.1",      // carrier-grade NAT
		"0.0.0.0", "255.255.255.255", "224.0.0.1",
		"::1", "::", "fe80::1", "fc00::1", "fd12:3456::1",
		"::ffff:127.0.0.1", "::ffff:169.254.169.254",
	}
	for _, raw := range blocked {
		if !IsBlockedIP(net.ParseIP(raw)) {
			t.Errorf("%s must be blocked", raw)
		}
	}
	for _, raw := range []string{"8.8.8.8", "1.1.1.1", "93.184.216.34", "2606:4700:4700::1111"} {
		if IsBlockedIP(net.ParseIP(raw)) {
			t.Errorf("%s must be allowed", raw)
		}
	}
	if !IsBlockedIP(nil) {
		t.Error("a nil address must be blocked")
	}
}

// The guard runs on the address actually dialed, so a hostname that passes
// a name-based check but resolves to loopback is still refused.
func TestGuardedClientRefusesLoopbackAtDialTime(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hit = true
		_, _ = io.WriteString(w, "internal")
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))

	guarded := NewHTTPClient(2*time.Second, nil)
	for _, target := range []string{srv.URL, "http://localhost:" + port} {
		resp, err := guarded.Get(target)
		if err == nil {
			resp.Body.Close()
			t.Fatalf("guarded client reached %s", target)
		}
		if !errors.Is(err, ErrBlockedAddress) {
			t.Fatalf("expected ErrBlockedAddress for %s, got %v", target, err)
		}
	}
	if hit {
		t.Fatal("the loopback server was reached through the guarded client")
	}

	open := NewHTTPClient(2*time.Second, func() bool { return false })
	resp, err := open.Get(srv.URL)
	if err != nil {
		t.Fatalf("client with the guard disabled must reach the test server: %v", err)
	}
	resp.Body.Close()
}

func TestWithRedirectCheckValidatesEveryHop(t *testing.T) {
	secretHit := false
	secret := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secretHit = true
		_, _ = io.WriteString(w, "secret")
	}))
	defer secret.Close()
	_, secretPort, _ := net.SplitHostPort(strings.TrimPrefix(secret.URL, "http://"))

	// The entry server is reached as 127.0.0.1 and redirects to the other
	// server under a different hostname, which the allowlist rejects.
	entry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://localhost:"+secretPort+"/", http.StatusFound)
	}))
	defer entry.Close()

	base := NewHTTPClient(2*time.Second, func() bool { return false })
	allowOnly := func(allowed string) func(string) error {
		return func(host string) error {
			if host != allowed {
				return fmt.Errorf("host %s not allowed", host)
			}
			return nil
		}
	}

	resp, err := WithRedirectCheck(base, allowOnly("127.0.0.1")).Get(entry.URL)
	if err == nil {
		resp.Body.Close()
		t.Fatal("redirect to a host outside the allowlist must fail")
	}
	if secretHit {
		t.Fatal("the redirect target was contacted")
	}

	loop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, r.URL.Path+"x", http.StatusFound)
	}))
	defer loop.Close()
	resp, err = WithRedirectCheck(base, func(string) error { return nil }).Get(loop.URL + "/")
	if err == nil {
		resp.Body.Close()
		t.Fatal("an endless redirect chain must be cut off")
	}
	if !strings.Contains(err.Error(), "redirects") {
		t.Fatalf("expected the redirect limit error, got %v", err)
	}
}
