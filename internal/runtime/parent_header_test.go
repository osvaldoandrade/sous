package runtime

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/observability"
)

// headerServer records the X-CS-Parent-Activation of each request it gets.
func headerServer(t *testing.T) (*httptest.Server, <-chan string) {
	t.Helper()
	seen := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get(observability.ParentActivationHeader)
	}))
	t.Cleanup(srv.Close)
	return srv, seen
}

// A host that is not the installation's gateway never gets the activation
// that calls it, whether the runtime or the function would send it.
func TestTheParentActivationDoesNotGoToOtherHosts(t *testing.T) {
	srv, seen := headerServer(t)
	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	for name, options := range map[string]string{
		"sent by the runtime": `{}`,
		"set by the function": `{ headers: { "X-CS-Parent-Activation": "act-forged" } }`,
		"in another spelling": `{ headers: { "x-cs-parent-activation": "act-forged" } }`,
	} {
		t.Run(name, func(t *testing.T) {
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
			js := `export default function(event) { cs.http.fetch(event.url, ` + options + `); return { statusCode: 200 } }`
			ctx := observability.WithParent(t.Context(), "act-parent")
			out := r.Execute(ctx, buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": srv.URL}, time.Now().Add(2*time.Second)))
			if out.Status != "success" {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
			if got := <-seen; got != "" {
				t.Fatalf("a host that is not the gateway got %s: %q", observability.ParentActivationHeader, got)
			}
		})
	}
}

// The gateway gets the activation that calls it, always the runtime's: a
// function cannot set another.
func TestTheParentActivationGoesToTheGateway(t *testing.T) {
	gateway, seen := headerServer(t)
	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	for name, options := range map[string]string{
		"sent by the runtime":           `{}`,
		"set otherwise by the function": `{ headers: { "X-CS-Parent-Activation": "act-forged" } }`,
	} {
		t.Run(name, func(t *testing.T) {
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
			js := `export default function(event) { cs.http.fetch(event.url, ` + options + `); return { statusCode: 200 } }`
			ctx := observability.WithParentHosts(observability.WithParent(t.Context(), "act-parent"), []string{"127.0.0.1"})
			out := r.Execute(ctx, buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": gateway.URL}, time.Now().Add(2*time.Second)))
			if out.Status != "success" {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
			if got := <-seen; got != "act-parent" {
				t.Fatalf("the gateway got %s %q, want act-parent", observability.ParentActivationHeader, got)
			}
		})
	}
}

// A redirect takes the activation to the gateway, and not away from it.
func TestRedirectsCarryTheParentActivationOnlyToTheGateway(t *testing.T) {
	other, seenByOther := headerServer(t)
	_, otherPort, _ := net.SplitHostPort(strings.TrimPrefix(other.URL, "http://"))
	seenByGateway := make(chan string, 8)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenByGateway <- r.Header.Get(observability.ParentActivationHeader)
		if r.URL.Path == "/away" {
			http.Redirect(w, r, "http://localhost:"+otherPort+"/", http.StatusFound)
		}
	}))
	defer gateway.Close()
	_, gatewayPort, _ := net.SplitHostPort(strings.TrimPrefix(gateway.URL, "http://"))

	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1", "localhost"}
	// The gateway is 127.0.0.1; localhost, the same machine by another
	// name, stands for a host that is not the gateway.
	ctx := observability.WithParentHosts(observability.WithParent(t.Context(), "act-parent"), []string{"127.0.0.1"})
	run := func(url string) {
		t.Helper()
		r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
		r.SetAllowPrivateIPCheck(false) // the test servers listen on loopback
		js := `export default function(event) { cs.http.fetch(event.url); return { statusCode: 200 } }`
		out := r.Execute(ctx, buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": url}, time.Now().Add(2*time.Second)))
		if out.Status != "success" {
			t.Fatalf("outcome = %s %+v", out.Status, out.Error)
		}
	}

	run(gateway.URL + "/away")
	if got := <-seenByGateway; got != "act-parent" {
		t.Fatalf("the gateway got %q", got)
	}
	if got := <-seenByOther; got != "" {
		t.Fatalf("a redirect from the gateway took %q to another host", got)
	}

	towardGateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://127.0.0.1:"+gatewayPort+"/", http.StatusFound)
	}))
	defer towardGateway.Close()
	run(strings.Replace(towardGateway.URL, "127.0.0.1", "localhost", 1))
	if got := <-seenByGateway; got != "act-parent" {
		t.Fatalf("the gateway, reached by a redirect, got %q", got)
	}
}
