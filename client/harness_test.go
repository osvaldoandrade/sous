package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"
)

// request is a request the fake server received.
type request struct {
	Method string
	// Path is the path as sent, escaped.
	Path   string
	Query  url.Values
	Header http.Header
	Body   []byte
}

// harness is a client of a fake server that records the requests it gets and
// answers them with a handler, and that records the waits of the retries
// instead of sleeping.
type harness struct {
	t      *testing.T
	c      *Client
	srv    *httptest.Server
	mu     sync.Mutex
	got    []request
	sleeps []time.Duration
	answer func(w http.ResponseWriter, r request)
}

// newHarness returns a harness of a client of tenant acme and namespace
// payments, whose server answers with answer.
func newHarness(t *testing.T, answer func(w http.ResponseWriter, r request), opts ...func(*Options)) *harness {
	t.Helper()
	h := &harness{t: t, answer: answer}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read the request body: %v", err)
		}
		req := request{Method: r.Method, Path: r.URL.EscapedPath(), Query: r.URL.Query(), Header: r.Header.Clone(), Body: body}
		h.mu.Lock()
		h.got = append(h.got, req)
		h.mu.Unlock()
		h.answer(w, req)
	}))
	t.Cleanup(h.srv.Close)
	o := Options{BaseURL: h.srv.URL, Tenant: "acme", Namespace: "payments"}
	for _, opt := range opts {
		opt(&o)
	}
	c, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	c.t.sleep = func(ctx context.Context, d time.Duration) error {
		h.mu.Lock()
		h.sleeps = append(h.sleeps, d)
		h.mu.Unlock()
		return ctx.Err()
	}
	// The backoff without its random part: the half of the delay.
	c.t.jitter = func(int64) int64 { return 0 }
	h.c = c
	return h
}

// requests returns the requests the server received.
func (h *harness) requests() []request {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]request(nil), h.got...)
}

// waits returns the waits of the retries.
func (h *harness) waits() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]time.Duration(nil), h.sleeps...)
}

// only returns the one request the server received.
func (h *harness) only() request {
	h.t.Helper()
	got := h.requests()
	if len(got) != 1 {
		h.t.Fatalf("the server got %d requests, want 1: %+v", len(got), got)
	}
	return got[0]
}

// writeJSON answers with status and the JSON of v.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError answers with status and an error envelope of code.
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": code, "message": message, "request_id": "req_1"}})
}

// ok answers every request with 200 and the JSON of v.
func ok(v any) func(http.ResponseWriter, request) {
	return func(w http.ResponseWriter, _ request) { writeJSON(w, http.StatusOK, v) }
}

// jsonEqual reports whether two JSON documents hold the same values.
func jsonEqual(t *testing.T, got []byte, want string) bool {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		t.Fatalf("the body %q is not JSON: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &b); err != nil {
		t.Fatalf("the wanted body %q is not JSON: %v", want, err)
	}
	ra, _ := json.Marshal(a)
	rb, _ := json.Marshal(b)
	return string(ra) == string(rb)
}
