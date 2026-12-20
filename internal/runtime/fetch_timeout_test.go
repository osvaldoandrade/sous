package runtime

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// slowServer answers after delay, or when its caller gives up.
func slowServer(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(delay):
			_, _ = w.Write([]byte("late"))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A fetch may take as long as http.timeoutMs of the manifest allows, beyond
// five seconds too.
func TestAFetchMayTakeAsLongAsTheManifestAllows(t *testing.T) {
	t.Parallel()
	srv := slowServer(t, 5500*time.Millisecond)
	manifest := baseManifest()
	manifest.Limits.TimeoutMS = 10000
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	manifest.Capabilities.HTTP.TimeoutMS = 8000
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
	js := `export default function(event) { return { statusCode: 200, body: String(cs.http.fetch(event.url).status) } }`
	out := r.Execute(t.Context(), buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": srv.URL}, time.Now().Add(10*time.Second)))
	if out.Status != "success" || out.Result == nil || out.Result.Body != "200" {
		t.Fatalf("a fetch of 5.5 s under http.timeoutMs 8000 = %s %+v", out.Status, out.Error)
	}
}

// A fetch ends at the deadline of the function when that comes before
// http.timeoutMs, and the function times out.
func TestAFetchEndsAtTheDeadlineOfTheFunction(t *testing.T) {
	t.Parallel()
	srv := slowServer(t, 5*time.Second)
	manifest := baseManifest()
	manifest.Limits.TimeoutMS = 10000
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	manifest.Capabilities.HTTP.TimeoutMS = 30000
	r := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
	js := `export default function(event) { cs.http.fetch(event.url); return { statusCode: 200 } }`
	started := time.Now()
	out := r.Execute(t.Context(), buildBundle(t, manifest, js), invocationReq("api", map[string]any{"url": srv.URL}, time.Now().Add(300*time.Millisecond)))
	if out.Status != "timeout" || out.Error == nil || out.Error.Type != "Timeout" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the fetch outlived the deadline of 300 ms by %v", elapsed)
	}
}

func TestFetchTimeout(t *testing.T) {
	cases := []struct {
		manifest, requested int
		want                time.Duration
	}{
		{manifest: 8000, requested: 0, want: 8 * time.Second},
		{manifest: 8000, requested: 250, want: 250 * time.Millisecond},
		{manifest: 8000, requested: 30000, want: 8 * time.Second}, // a call cannot ask for more
		{manifest: 8000, requested: -1, want: 8 * time.Second},
	}
	for _, tc := range cases {
		if got := FetchTimeout(tc.manifest, tc.requested); got != tc.want {
			t.Errorf("FetchTimeout(%d, %d) = %v, want %v", tc.manifest, tc.requested, got, tc.want)
		}
	}
}
