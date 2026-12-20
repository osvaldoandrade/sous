package runtime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// cs.http.fetch takes any subset of its options, or none, and leaves what is
// missing at its default.
func TestFetchTakesPartialOptions(t *testing.T) {
	type seen struct{ method, body, header string }
	got := make(chan seen, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- seen{r.Method, string(body), r.Header.Get("X-Test")}
	}))
	defer srv.Close()

	cases := []struct {
		name    string
		options string
		want    seen
	}{
		{name: "method and body", options: `{ method: "post", body: "x" }`, want: seen{method: "POST", body: "x"}},
		{name: "empty headers", options: `{ headers: {} }`, want: seen{method: "GET"}},
		{name: "headers only", options: `{ headers: { "X-Test": "yes" } }`, want: seen{method: "GET", header: "yes"}},
		{name: "no options", options: `{}`, want: seen{method: "GET"}},
		{name: "null options", options: `null`, want: seen{method: "GET"}},
		{name: "undefined options", options: `undefined`, want: seen{method: "GET"}},
		{name: "null members", options: `{ method: null, body: null, headers: null, timeoutMs: null }`, want: seen{method: "GET"}},
		{name: "a timeout only", options: `{ timeoutMs: 500 }`, want: seen{method: "GET"}},
	}
	manifest := baseManifest()
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
			js := `export default function(event) { return { statusCode: 200, body: String(cs.http.fetch(event.url, ` + tc.options + `).status) } }`
			out := r.Execute(t.Context(), buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": srv.URL}, time.Now().Add(2*time.Second)))
			if out.Status != "success" || out.Result == nil || out.Result.Body != "200" {
				t.Fatalf("outcome = %s %+v %+v", out.Status, out.Error, out.Result)
			}
			if s := <-got; s != tc.want {
				t.Fatalf("the request was %+v, want %+v", s, tc.want)
			}
		})
	}
}

// panickingKV fails as a broken provider would: it panics.
type panickingKV struct{ MemoryKV }

func (*panickingKV) Get(context.Context, string, string) (string, error) {
	var m map[string]string
	m["boom"] = "x" //nolint:staticcheck // SA5000: the provider panics on purpose, as a broken one would
	return "", nil
}

// A panic in a host function fails the invocation with RuntimePanic and a
// message that gives nothing of the runtime away. It does not end the
// process.
func TestAPanicOfTheRuntimeFailsTheInvocation(t *testing.T) {
	r := NewRunner(&panickingKV{}, NopCodeQ{}, 0, 0, 0)
	js := `export default function() { cs.kv.get("ctr:x"); return { statusCode: 200 } }`
	out := r.Execute(t.Context(), buildBundle(t, baseManifest(), js), invocationReq("api", map[string]any{}, time.Now().Add(2*time.Second)))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "RuntimePanic" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if strings.Contains(out.Error.Message, "nil map") || strings.Contains(out.Error.Message, "goroutine") {
		t.Fatalf("the message gives the runtime away: %q", out.Error.Message)
	}
}

// What a function throws or returns may run its own code when it is read: a
// toString, a getter. When that code throws too, the function failed with an
// exception; when it runs on, the function times out. The process that runs
// it goes on.
func TestValuesThatThrowWhenReadFailTheFunctionOnly(t *testing.T) {
	cases := map[string]struct{ js, errType string }{
		"a thrown value whose text throws":      {`export default function() { throw { toString() { throw new Error("no") } } }`, "Exception"},
		"a rejection whose stack throws":        {`export default async function() { throw { get stack() { throw new Error("no") } } }`, "Exception"},
		"a rejection whose text throws":         {`export default async function() { throw { toString() { throw new Error("no") } } }`, "Exception"},
		"a result whose status throws":          {`export default function() { return { get statusCode() { throw new Error("no") } } }`, "Exception"},
		"a thrown value whose text never stops": {`export default function() { throw { toString() { for (;;) {} } } }`, "Timeout"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
			manifest := baseManifest()
			manifest.Limits.TimeoutMS = 300
			out := r.Execute(t.Context(), buildBundle(t, manifest, tc.js), invocationReq("api", map[string]any{}, time.Now().Add(300*time.Millisecond)))
			if out.Status == "success" || out.Error == nil || out.Error.Type != tc.errType {
				t.Fatalf("outcome = %s %+v, want %s", out.Status, out.Error, tc.errType)
			}
		})
	}
}
