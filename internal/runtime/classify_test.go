package runtime

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// What a function throws is an exception, whatever its text says: the text
// of an error never makes it a timeout, an egress denial or a missing
// import, which only the platform can tell.
func TestWhatAFunctionThrowsIsAnException(t *testing.T) {
	cases := map[string]string{
		"an error that names a timeout":         `export default function() { throw new Error("payment gateway timeout") }`,
		"an async error that names a timeout":   `export default async function() { throw new Error("upstream timeout") }`,
		"a string that names an egress denial":  `export default function() { throw "CS_EGRESS_DENIED: no" }`,
		"an async egress denial in an error":    `export default async function() { throw new Error("CS_EGRESS_DENIED") }`,
		"an error that names a missing import":  `export default function() { throw new Error("CS_IMPORT_NOT_FOUND: x") }`,
		"a rejection that names a cancellation": `export default async function() { throw new Error("invocation canceled") }`,
	}
	for name, js := range cases {
		t.Run(name, func(t *testing.T) {
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			out := r.Execute(t.Context(), buildBundle(t, baseManifest(), js), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
			if out.Status != "error" || out.Error == nil || out.Error.Type != "Exception" || out.ResolvedCode != cserrors.CSRuntimeException {
				t.Fatalf("outcome = %s %+v (%s), want error Exception (%s)", out.Status, out.Error, out.ResolvedCode, cserrors.CSRuntimeException)
			}
		})
	}
}

// A call that ran out of its own time, while the function still had time,
// failed the function with an exception: the function did not time out.
func TestAFetchThatTimesOutIsNotTheFunctionTimingOut(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer slow.Close()

	manifest := baseManifest()
	manifest.Limits.TimeoutMS = 5000
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
	js := `export default function(event) { cs.http.fetch(event.url, { method: "GET", headers: {}, body: "", timeoutMs: 50 }); return { statusCode: 200 } }`
	out := r.Execute(t.Context(), buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": slow.URL}, time.Now().Add(5*time.Second)))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "Exception" || out.ResolvedCode != cserrors.CSRuntimeException {
		t.Fatalf("outcome = %s %+v (%s), want error Exception", out.Status, out.Error, out.ResolvedCode)
	}
}

// The failures the platform detects keep their class, thrown or rejected.
func TestFailuresThePlatformDetectsKeepTheirClass(t *testing.T) {
	denyAll, err := egress.Compile(egress.Policy{DefaultDeny: true})
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		js       string
		deadline time.Duration
		status   string
		errType  string
		code     cserrors.Code
	}{
		"an egress denial": {
			js:     `export default function() { cs.http.fetch("http://example.com/") }`,
			status: "error", errType: "EgressDenied", code: cserrors.CSEgressDenied,
		},
		"an egress denial in an async function": {
			js:     `export default async function() { cs.http.fetch("http://example.com/") }`,
			status: "error", errType: "EgressDenied", code: cserrors.CSEgressDenied,
		},
		"an egress denial caught and thrown again": {
			js:     `export default async function() { try { cs.http.fetch("http://example.com/") } catch (e) { throw e } }`,
			status: "error", errType: "EgressDenied", code: cserrors.CSEgressDenied,
		},
		"the deadline": {
			js:       `export default function() { for (;;) {} }`,
			deadline: 50 * time.Millisecond,
			status:   "timeout", errType: "Timeout", code: cserrors.CSRuntimeTimeout,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			deadline := tc.deadline
			if deadline == 0 {
				deadline = 2 * time.Second
			}
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			ctx := WithEgressMatcher(t.Context(), denyAll)
			out := r.Execute(ctx, buildBundle(t, baseManifest(), tc.js), invocationReq("api", map[string]any{}, time.Now().Add(deadline)))
			if out.Status != tc.status || out.Error == nil || out.Error.Type != tc.errType || out.ResolvedCode != tc.code {
				t.Fatalf("outcome = %s %+v (%s), want %s %s (%s)", out.Status, out.Error, out.ResolvedCode, tc.status, tc.errType, tc.code)
			}
			if tc.code == cserrors.CSEgressDenied && !strings.Contains(out.Error.Message, "egress denied") {
				t.Fatalf("message = %q", out.Error.Message)
			}
		})
	}
}
