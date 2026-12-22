package wasm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/observability"
)

// A host that is not the installation's gateway never gets the activation
// that calls it, whether the runtime or the module would send it.
func TestTheParentActivationDoesNotGoToOtherHostsFromAModule(t *testing.T) {
	seen := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get(observability.ParentActivationHeader)
	}))
	defer srv.Close()
	for name, headers := range map[string]map[string]string{
		"sent by the runtime": nil,
		"set by the module":   {"X-CS-Parent-Activation": "act-forged"},
	} {
		t.Run(name, func(t *testing.T) {
			requestJSON, err := json.Marshal(map[string]any{"url": srv.URL, "headers": headers})
			if err != nil {
				t.Fatal(err)
			}
			r := NewRunner(nil, nil, 0, 0, 0).applyOptions(disablePrivateIPCheck())
			ctx := observability.WithParent(context.Background(), "act-parent")
			out := r.Execute(ctx, buildWasmBundle(t, buildFetchModule(t, requestJSON), defaultManifest()), invocation(2*time.Second))
			if out.Status != "success" {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
			if got := <-seen; got != "" {
				t.Fatalf("a host that is not the gateway got %s: %q", observability.ParentActivationHeader, got)
			}
		})
	}
}
