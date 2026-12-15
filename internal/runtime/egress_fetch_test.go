package runtime

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// cs.http.fetch must apply the allowlist to redirect targets too: an allowed
// host cannot be used as a springboard to a host the manifest never listed.
func TestFetchRevalidatesRedirectTargets(t *testing.T) {
	secretHit := false
	secret := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secretHit = true
		_, _ = io.WriteString(w, "secret")
	}))
	defer secret.Close()
	_, secretPort, _ := net.SplitHostPort(strings.TrimPrefix(secret.URL, "http://"))

	entry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://localhost:"+secretPort+"/", http.StatusFound)
	}))
	defer entry.Close()

	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	r.SetAllowPrivateIPCheck(false) // both test servers listen on loopback

	js := `export default function(event){
  const resp = cs.http.fetch(event.url)
  return { statusCode: 200, body: String(resp.status) }
}`
	out := r.Execute(t.Context(), buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": entry.URL}, time.Now().Add(time.Second)))
	if out.Status != "error" || out.Error == nil || !strings.Contains(out.Error.Message, "host not allowed") {
		t.Fatalf("redirect to an unlisted host must fail the fetch, got %+v error=%+v", out, out.Error)
	}
	if secretHit {
		t.Fatal("the redirect target was contacted")
	}
}

// With the guard on, a listed hostname that resolves to loopback is refused.
func TestFetchRefusesLoopbackEvenWhenHostIsListed(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit = true }))
	defer srv.Close()

	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1", "localhost"}
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)

	js := `export default function(event){ cs.http.fetch(event.url); return { statusCode: 200, body: "ok" } }`
	for _, target := range []string{srv.URL, strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)} {
		out := r.Execute(t.Context(), buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": target}, time.Now().Add(time.Second)))
		if out.Status != "error" {
			t.Fatalf("fetch of %s must be refused, got %+v", target, out)
		}
	}
	if hit {
		t.Fatal("the loopback server was reached")
	}
}
