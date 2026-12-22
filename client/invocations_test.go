package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// statuses answers the reads of an activation with each status in turn, the
// last one again after the others.
func statuses(list ...string) func(http.ResponseWriter, request) {
	var n atomic.Int32
	return func(w http.ResponseWriter, _ request) {
		i := int(n.Add(1)) - 1
		writeJSON(w, http.StatusOK, api.Activation{ActivationID: "act-1", Status: list[min(i, len(list)-1)]})
	}
}

func TestWaitReadsTheActivationUntilItEnds(t *testing.T) {
	h := newHarness(t, statuses(api.ActivationQueued, api.ActivationRunning, "success"))
	got, err := h.c.Invocations.Wait(context.Background(), "act-1")
	if err != nil || got.Status != "success" {
		t.Fatalf("%+v, %v", got, err)
	}
	reqs := h.requests()
	if len(reqs) != 3 {
		t.Fatalf("%d requests", len(reqs))
	}
	for _, r := range reqs {
		if r.Path != "/v1/tenants/acme/activations/act-1" || r.Query.Get("wait") != "60s" {
			t.Errorf("request %s?%s", r.Path, r.Query.Encode())
		}
	}
	// The fake server answers at once, without holding the request: the
	// client pauses between the reads, more each time.
	if got := h.waits(); !equalDurations(got, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}) {
		t.Errorf("waits %v", got)
	}
}

func TestWaitHoldsWithinItsDeadline(t *testing.T) {
	h := newHarness(t, statuses("timeout"))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := h.c.Invocations.Wait(ctx, "act-1"); err != nil {
		t.Fatal(err)
	}
	if w := h.only().Query.Get("wait"); w != "17s" && w != "18s" {
		t.Errorf("wait %s within a deadline of 20s", w)
	}
	h = newHarness(t, statuses("error"), func(o *Options) { o.HTTPClient = &http.Client{Timeout: 30 * time.Second} })
	if _, err := h.c.Invocations.Wait(context.Background(), "act-1"); err != nil {
		t.Fatal(err)
	}
	if w := h.only().Query.Get("wait"); w != "28s" {
		t.Errorf("wait %s within an HTTP client timeout of 30s", w)
	}
}

func TestWaitEndsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	h := newHarness(t, statuses(api.ActivationRunning))
	// The context ends while the client pauses between two reads.
	h.c.t.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	got, err := h.c.Invocations.Wait(ctx, "act-1")
	if !errors.Is(err, context.Canceled) || got.Status != api.ActivationRunning {
		t.Fatalf("%+v, %v", got, err)
	}
}

func TestWaitReturnsTheErrorOfTheRead(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		writeError(w, http.StatusGone, string(api.CodeActivationTTLExpired), "expired")
	})
	if _, err := h.c.Invocations.Wait(context.Background(), "act-1"); ErrorCodeOf(err) != api.CodeActivationTTLExpired {
		t.Fatalf("error %v", err)
	}
}

// gateway is a harness whose control plane and gateway are two servers.
func gateway(t *testing.T, answer func(http.ResponseWriter, request)) (*harness, *harness) {
	t.Helper()
	gw := newHarness(t, answer)
	control := newHarness(t, func(w http.ResponseWriter, _ request) {
		t.Error("the control plane got a request of the gateway")
	}, func(o *Options) {
		o.GatewayURL = gw.srv.URL
		o.TokenSource = StaticToken("tok")
	})
	control.c.t.sleep = gw.c.t.sleep
	control.c.t.jitter = gw.c.t.jitter
	return control, gw
}

func TestHTTPSendsTheRequestToTheGateway(t *testing.T) {
	control, gw := gateway(t, func(w http.ResponseWriter, r request) {
		w.Header().Set("X-From", "function")
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("short and stout"))
	})
	resp, err := control.c.Invocations.HTTP(context.Background(), WebRequest{
		Function: "reconcile",
		Ref:      "prod",
		Method:   http.MethodPatch,
		Path:     "/orders/42/..//a b",
		Query:    url.Values{"dry": {"true"}},
		Header:   http.Header{"Content-Type": {"text/plain"}},
		Body:     []byte("hello"),
	}, IdempotencyKey(key))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusTeapot || string(resp.Body) != "short and stout" || resp.Header.Get("X-From") != "function" || resp.Replayed {
		t.Errorf("response %+v", resp)
	}
	r := gw.only()
	if r.Method != http.MethodPatch || r.Path != "/v1/web/acme/payments/reconcile/prod/orders/42/%2E%2E//a%20b" {
		t.Errorf("request %s %s", r.Method, r.Path)
	}
	if r.Query.Get("dry") != "true" || string(r.Body) != "hello" || r.Header.Get("Content-Type") != "text/plain" ||
		r.Header.Get("Authorization") != "Bearer tok" || r.Header.Get("Idempotency-Key") != key {
		t.Errorf("request %+v", r)
	}
}

func TestHTTPWithoutAPathOrAMethod(t *testing.T) {
	control, gw := gateway(t, func(w http.ResponseWriter, _ request) {
		w.Header().Set("X-CS-Idempotency-Replay", "1")
		_, _ = w.Write([]byte(`{"error":"a body of the function"}`))
	})
	resp, err := control.c.Invocations.HTTP(context.Background(), WebRequest{Function: "reconcile", Ref: "3"})
	if err != nil || resp.StatusCode != http.StatusOK || !resp.Replayed {
		t.Fatalf("%+v, %v", resp, err)
	}
	if r := gw.only(); r.Method != http.MethodGet || r.Path != "/v1/web/acme/payments/reconcile/3" {
		t.Errorf("request %s %s", r.Method, r.Path)
	}
}

// An error envelope came from the gateway; any other answer, whatever its
// status, is the function's.
func TestHTTPTellsTheGatewayFromTheFunction(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		code   api.ErrorCode
	}{
		{"the function's 500", 500, `{"message":"my own error"}`, ""},
		{"the function's 404", 404, "not here", ""},
		{"the function's envelope-like body", 400, `{"error":{"code":"MINE"}}`, ""},
		{"a function that threw", 500, `{"error":{"code":"CS_RUNTIME_EXCEPTION","message":"boom"}}`, api.CodeRuntimeException},
		{"a function out of time", 504, `{"error":{"code":"CS_RUNTIME_TIMEOUT","message":"late"}}`, api.CodeRuntimeTimeout},
		{"a refused token", 403, `{"error":{"code":"CS_AUTHZ_ROLE_MISSING","message":"no"}}`, api.CodeAuthzRoleMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, _ := gateway(t, func(w http.ResponseWriter, _ request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			resp, err := control.c.Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "prod", Method: http.MethodPost})
			if tc.code == "" {
				if err != nil || resp.StatusCode != tc.status || string(resp.Body) != tc.body {
					t.Fatalf("%+v, %v", resp, err)
				}
				return
			}
			if ErrorCodeOf(err) != tc.code || StatusOf(err) != tc.status || resp != nil {
				t.Fatalf("%+v, %v", resp, err)
			}
		})
	}
}

// The gateway's refusals say that nothing ran: a keyed request is sent
// again. A function's own 503 says nothing of the kind.
func TestHTTPRetriesOnlyTheRefusalsOfTheGateway(t *testing.T) {
	for _, tc := range []struct {
		name     string
		body     string
		key      bool
		requests int
	}{
		{"a refusal of the gateway, with a key", `{"error":{"code":"CS_CONCURRENCY_LIMIT","message":"full"}}`, true, 2},
		{"a refusal of the gateway, without a key", `{"error":{"code":"CS_CONCURRENCY_LIMIT","message":"full"}}`, false, 1},
		{"the function's own 503", "busy", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var n atomic.Int32
			control, gw := gateway(t, func(w http.ResponseWriter, _ request) {
				if n.Add(1) > 1 {
					_, _ = w.Write([]byte("done"))
					return
				}
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(tc.body))
			})
			var opts []CallOption
			if tc.key {
				opts = append(opts, IdempotencyKey(key))
			}
			_, _ = control.c.Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "prod", Method: http.MethodPost}, opts...)
			if got := len(gw.requests()); got != tc.requests {
				t.Errorf("%d requests, want %d", got, tc.requests)
			}
		})
	}
}

func TestHTTPNeedsAFunctionAndARef(t *testing.T) {
	control, gw := gateway(t, nil)
	for _, req := range []WebRequest{{Ref: "prod"}, {Function: "fn"}} {
		if _, err := control.c.Invocations.HTTP(context.Background(), req); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%+v: %v", req, err)
		}
	}
	if _, err := control.c.WithTenant("").Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "1"}); !errors.Is(err, ErrNoTenant) {
		t.Errorf("no tenant: %v", err)
	}
	if len(gw.requests()) != 0 {
		t.Error("an invalid request reached the gateway")
	}
}

func TestAFunctionThatFailedIsNoError(t *testing.T) {
	h := newHarness(t, ok(api.InvokeResult{ActivationID: "act-1", Status: "error", Error: &api.InvocationError{Type: "TypeError", Message: "x is undefined"}}))
	got, err := h.c.Invocations.Sync(context.Background(), "fn", api.InvokeRef{Alias: "prod"}, nil)
	if err != nil || got.Status != "error" || got.Error == nil || !strings.Contains(got.Error.Message, "undefined") {
		t.Fatalf("%+v, %v", got, err)
	}
}
