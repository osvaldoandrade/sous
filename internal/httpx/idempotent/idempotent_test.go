package idempotent

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/idempotency"
)

// api is a handler behind the middleware that counts its runs and answers
// what answer says.
type api struct {
	mu      sync.Mutex
	runs    int
	bodies  []string
	ids     []string
	answer  func(w http.ResponseWriter)
	handler http.Handler
}

func newAPI(t *testing.T, opts Options) *api {
	t.Helper()
	a := &api{answer: func(w http.ResponseWriter) {
		w.Header().Set("Location", "/things/1")
		httpx.WriteJSON(w, http.StatusCreated, map[string]string{"id": "1"})
	}}
	if opts.Store == nil {
		opts.Store = idempotency.NewMemoryStore(nil)
	}
	if opts.Hold == nil {
		opts.Hold = func(*http.Request) time.Duration { return time.Minute }
	}
	if opts.Scope == nil {
		opts.Scope = func(r *http.Request) []string { return []string{r.Header.Get("X-Caller")} }
	}
	opts.TTL = time.Hour
	a.handler = Middleware(opts)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		a.mu.Lock()
		a.runs++
		a.bodies = append(a.bodies, string(body))
		a.ids = append(a.ids, KeyedID(r.Context()))
		answer := a.answer
		a.mu.Unlock()
		answer(w)
	}))
	return a
}

func (a *api) send(method, key, caller, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/things", strings.NewReader(body))
	if key != "" {
		req.Header.Set(Header, key)
	}
	req.Header.Set("X-Caller", caller)
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	return rec
}

func codeOf(t *testing.T, rec *httptest.ResponseRecorder) cserrors.Code {
	t.Helper()
	var env httpx.ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("not an error envelope: %s", rec.Body)
	}
	return env.Error.Code
}

// The same request again with its key gets the stored answer, and the handler
// runs once; another request with the key is a conflict.
func TestARequestWithAKeyTakesEffectOnce(t *testing.T) {
	a := newAPI(t, Options{})
	first := a.send(http.MethodPost, "order-0001", "ana", `{"n":1}`)
	again := a.send(http.MethodPost, "order-0001", "ana", `{"n":1}`)
	if first.Code != http.StatusCreated || first.Header().Get(ReplayHeader) != "" {
		t.Fatalf("first: %d %v", first.Code, first.Header())
	}
	if again.Code != http.StatusCreated || again.Header().Get(ReplayHeader) != "1" || again.Header().Get("Location") != "/things/1" || again.Body.String() != first.Body.String() {
		t.Fatalf("replay: %d %v %s", again.Code, again.Header(), again.Body)
	}
	if a.runs != 1 || a.bodies[0] != `{"n":1}` {
		t.Fatalf("the handler ran %d times with %q", a.runs, a.bodies)
	}
	if other := a.send(http.MethodPost, "order-0001", "ana", `{"n":2}`); other.Code != http.StatusConflict || codeOf(t, other) != cserrors.CSIdempotencyConflict {
		t.Fatalf("another body: %d %s", other.Code, other.Body)
	}
	if a.runs != 1 {
		t.Fatalf("the handler ran for another body with the key")
	}
}

// Callers choose their keys apart: the same key of another caller is another
// request.
func TestKeysOfOtherCallersAreTheirOwn(t *testing.T) {
	a := newAPI(t, Options{})
	a.send(http.MethodPost, "order-0001", "ana", `{"n":1}`)
	if rec := a.send(http.MethodPost, "order-0001", "bob", `{"n":2}`); rec.Code != http.StatusCreated || rec.Header().Get(ReplayHeader) != "" {
		t.Fatalf("bob: %d %v", rec.Code, rec.Header())
	}
	if a.runs != 2 || a.ids[0] == a.ids[1] || a.ids[0] == "" {
		t.Fatalf("runs %d with IDs %q", a.runs, a.ids)
	}
}

// Only a success is stored: after an error, the request with the key runs
// again, under the same ID.
func TestAnErrorLetsTheKeyGo(t *testing.T) {
	a := newAPI(t, Options{})
	a.answer = func(w http.ResponseWriter) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSStorageUnavailable, "down"), "")
	}
	if rec := a.send(http.MethodPut, "order-0001", "ana", "x"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("first: %d", rec.Code)
	}
	a.answer = func(w http.ResponseWriter) { w.WriteHeader(http.StatusOK) }
	if rec := a.send(http.MethodPut, "order-0001", "ana", "x"); rec.Code != http.StatusOK || rec.Header().Get(ReplayHeader) != "" {
		t.Fatalf("retry: %d %v", rec.Code, rec.Header())
	}
	if a.runs != 2 || a.ids[0] != a.ids[1] {
		t.Fatalf("runs %d with IDs %q, want 2 with one ID", a.runs, a.ids)
	}
}

// The same request while the first one runs is told to come back.
func TestARequestInProgressHoldsItsKey(t *testing.T) {
	a := newAPI(t, Options{})
	release, running := make(chan struct{}), make(chan struct{})
	a.answer = func(w http.ResponseWriter) {
		close(running)
		<-release
		w.WriteHeader(http.StatusOK)
	}
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- a.send(http.MethodPost, "order-0001", "ana", "x") }()
	<-running
	rec := a.send(http.MethodPost, "order-0001", "ana", "x")
	if rec.Code != http.StatusConflict || rec.Header().Get("Retry-After") != "1" || codeOf(t, rec) != cserrors.CSIdempotencyConflict {
		t.Fatalf("during the run: %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
	close(release)
	if first := <-done; first.Code != http.StatusOK {
		t.Fatalf("first: %d", first.Code)
	}
	if rec := a.send(http.MethodPost, "order-0001", "ana", "x"); rec.Code != http.StatusOK || rec.Header().Get(ReplayHeader) != "1" {
		t.Fatalf("after the run: %d %v", rec.Code, rec.Header())
	}
}

// Requests without a key, reads and exempt requests pass through; a key of the
// wrong form and a body above the cap are refused.
func TestWhatTheMiddlewareLetsThroughAndRefuses(t *testing.T) {
	a := newAPI(t, Options{Exempt: func(r *http.Request) bool { return r.Header.Get("X-Caller") == "exempt" }, MaxBodyBytes: 8})
	for _, c := range []struct {
		method, key, caller string
	}{
		{http.MethodPost, "", "ana"},
		{http.MethodGet, "order-0001", "ana"},
		{http.MethodDelete, "order-0001", "ana"},
		{http.MethodPost, "order-0001", "exempt"},
	} {
		a.send(c.method, c.key, c.caller, "x")
		a.send(c.method, c.key, c.caller, "x")
	}
	if a.runs != 8 {
		t.Fatalf("the handler ran %d times, want 8", a.runs)
	}
	if rec := a.send(http.MethodPost, "short", "ana", "x"); rec.Code != http.StatusBadRequest || codeOf(t, rec) != cserrors.CSValidationFailed {
		t.Fatalf("a short key: %d %s", rec.Code, rec.Body)
	}
	if rec := a.send(http.MethodPost, "order-0002", "ana", "more than eight"); rec.Code != http.StatusRequestEntityTooLarge || codeOf(t, rec) != cserrors.CSBodyTooLarge {
		t.Fatalf("a large body: %d %s", rec.Code, rec.Body)
	}
	if a.runs != 8 {
		t.Fatalf("a refused request ran")
	}
}
