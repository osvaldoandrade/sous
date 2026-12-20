package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// cs fn publish sends a limit only when its flag is given; otherwise it
// sends 0, and the control plane takes the limit of the manifest.
func TestPublishSendsOnlyTheLimitsItIsGiven(t *testing.T) {
	setupConfigHome(t)
	var (
		mu   sync.Mutex
		body []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		body = raw
		mu.Unlock()
		_, _ = w.Write([]byte(`{"version":1}`))
	}))
	defer srv.Close()
	if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
		t.Fatal(err)
	}
	type limits struct {
		TimeoutMS      int `json:"timeout_ms"`
		MemoryMB       int `json:"memory_mb"`
		MaxConcurrency int `json:"max_concurrency"`
	}
	tests := []struct {
		name  string
		flags []string
		want  limits
	}{
		{name: "no flags", want: limits{}},
		{name: "timeout", flags: []string{"--timeout-ms", "60000"}, want: limits{TimeoutMS: 60000}},
		{name: "memory", flags: []string{"--memory-mb=128"}, want: limits{MemoryMB: 128}},
		{name: "both", flags: []string{"--memory-mb", "256", "--timeout-ms", "500"}, want: limits{TimeoutMS: 500, MemoryMB: 256}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append([]string{"fn", "publish", "hello", "--draft", "drf_1"}, tt.flags...)
			var err error
			captureStdout(t, func() { err = dispatch(args) })
			if err != nil {
				t.Fatalf("cs %v: %v", args, err)
			}
			mu.Lock()
			raw := body
			mu.Unlock()
			var sent struct {
				Config limits `json:"config"`
			}
			if err := json.Unmarshal(raw, &sent); err != nil {
				t.Fatalf("publish body %s: %v", raw, err)
			}
			if sent.Config != tt.want {
				t.Fatalf("cs %v sent the limits %+v, want %+v", args, sent.Config, tt.want)
			}
		})
	}
}

// cs fn invoke prints the answer of the control plane as before, and exits 3
// when the function ran and failed.
func TestInvokeExitsThreeWhenTheFunctionFails(t *testing.T) {
	setupConfigHome(t)
	tests := []struct {
		name     string
		status   int
		answer   string
		wantExit int
	}{
		{name: "success", status: http.StatusOK, answer: `{"activation_id":"a1","status":"success","result":{"statusCode":200}}`, wantExit: 0},
		{name: "queued", status: http.StatusAccepted, answer: `{"activation_id":"a1","status":"queued"}`, wantExit: 0},
		{name: "error", status: http.StatusOK, answer: `{"activation_id":"a1","status":"error","error":{"type":"Error","message":"boom"}}`, wantExit: 3},
		{name: "timeout", status: http.StatusOK, answer: `{"activation_id":"a1","status":"timeout","error":{"type":"Timeout","message":"deadline exceeded"}}`, wantExit: 3},
		{name: "server error", status: http.StatusInternalServerError, answer: `{"error":{"code":"CS_INTERNAL"}}`, wantExit: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.answer))
			}))
			defer srv.Close()
			if err := saveAuthConfig(authConfig{APIURL: srv.URL, Tenant: "acme-dev", Token: "tok"}); err != nil {
				t.Fatal(err)
			}
			var err error
			out := captureStdout(t, func() { err = dispatch([]string{"fn", "invoke", "hello@prod"}) })
			if got := exitCodeFor(err); got != tt.wantExit {
				t.Fatalf("cs fn invoke answered with %s: exit %d (%v), want %d", tt.answer, got, err, tt.wantExit)
			}
			if tt.status < 400 && strings.TrimSpace(out) != tt.answer {
				t.Fatalf("cs fn invoke printed %q, want the answer %q", out, tt.answer)
			}
		})
	}
}
