package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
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

// Activations.Get with Wait asks the server to hold its answer while the
// activation runs (?wait=), as long as Wait says: in whole seconds, one at
// least and 60 at most, and within the deadline of the context and the
// timeout of the HTTP client, as Invocations.Wait holds its reads. Without
// Wait, or with a wait of 0, it reads the activation as it is.
func TestActivationsGetWaitsAsLongAsWaitSays(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wait     CallOption
		deadline time.Duration
		timeout  time.Duration
		// want are the values of wait the server may get; none when empty.
		want []string
	}{
		{name: "no wait", wait: nil},
		{name: "a wait of 0", wait: Wait(0)},
		{name: "a wait below 0", wait: Wait(-time.Second)},
		{name: "a wait of 30 seconds", wait: Wait(30 * time.Second), want: []string{"30s"}},
		{name: "a wait longer than the server holds", wait: Wait(2 * time.Minute), want: []string{"60s"}},
		// A wait that nothing cuts is asked as it is, as the TypeScript and
		// Rust SDKs ask it: in milliseconds when it is not whole seconds.
		{name: "a wait of a second and a half", wait: Wait(1500 * time.Millisecond), want: []string{"1500ms"}},
		{name: "a wait shorter than a second", wait: Wait(100 * time.Millisecond), want: []string{"100ms"}},
		{name: "a wait shorter than a millisecond", wait: Wait(100 * time.Microsecond), want: []string{"1ms"}},
		{name: "a wait within the deadline", wait: Wait(5 * time.Second), deadline: 20 * time.Second, want: []string{"5s"}},
		{name: "a wait cut to the deadline", wait: Wait(time.Minute), deadline: 20 * time.Second, want: []string{"17s", "18s"}},
		{name: "a wait cut to the timeout of the HTTP client", wait: Wait(time.Minute), timeout: 30 * time.Second, want: []string{"28s"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, statuses(api.ActivationRunning), func(o *Options) {
				if tc.timeout > 0 {
					o.HTTPClient = &http.Client{Timeout: tc.timeout}
				}
			})
			ctx := context.Background()
			if tc.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.deadline)
				defer cancel()
			}
			got, err := h.c.Activations.Get(ctx, "act-1", tc.wait)
			if err != nil || got.Status != api.ActivationRunning {
				t.Fatalf("%+v, %v", got, err)
			}
			r := h.only()
			if r.Path != "/v1/tenants/acme/activations/act-1" {
				t.Errorf("path %s", r.Path)
			}
			wait, held := r.Query["wait"]
			switch {
			case len(tc.want) == 0 && held:
				t.Errorf("wait %q, want none", wait)
			case len(tc.want) > 0 && (len(wait) != 1 || !slices.Contains(tc.want, wait[0])):
				t.Errorf("wait %q, want one of %q", wait, tc.want)
			}
		})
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
		Path:     "/orders/42/...//a b",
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
	if r.Method != http.MethodPatch || r.Path != "/v1/web/acme/payments/reconcile/prod/orders/42/...//a%20b" {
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

// An error envelope in JSON came from the gateway; any other answer, whatever
// its status, is the function's.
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
				w.Header().Set("Content-Type", "application/json")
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

// An answer the gateway marks as the function's is the function's, even in the
// error envelope of Sous: it is no error, is not repeated, and renews no token.
func TestHTTPReadsAMarkedAnswerAsTheFunctions(t *testing.T) {
	const body = `{"error":{"code":"CS_RATE_LIMITED","message":"from the function"}}`
	for _, status := range []int{400, 401, 429, 500, 503} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			tokens := &refresher{}
			h := newHarness(t, func(w http.ResponseWriter, _ request) {
				w.Header().Set("X-CS-Answer-From", "function")
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
			}, func(o *Options) { o.TokenSource = tokens })
			resp, err := h.c.Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "prod"}, IdempotencyKey(key))
			if err != nil || resp.StatusCode != status || string(resp.Body) != body {
				t.Errorf("%+v, %v", resp, err)
			}
			if n := len(h.requests()); n != 1 {
				t.Errorf("%d requests, want 1", n)
			}
			if n := tokens.refreshes.Load(); n != 0 {
				t.Errorf("the token was renewed %d times", n)
			}
		})
	}
}

// Without the mark, as from a gateway older than it, an answer is the
// gateway's own error only with a status of 400 or more, a JSON content type
// and an envelope whose code starts with CS_. Any other answer is the
// function's: it is no error, and no reason to renew a token or to send the
// request again.
func TestHTTPReadsAnUnmarkedAnswerAsTheGatewaysOnlyInItsEnvelope(t *testing.T) {
	const envelope = `{"error":{"code":"CS_AUTHN_EXPIRED_TOKEN","message":"expired"}}`
	for _, tc := range []struct {
		name        string
		status      int
		contentType string
		body        string
		gateways    bool
	}{
		{"the envelope of the gateway", 401, "application/json", envelope, true},
		{"with a charset", 401, "application/json; charset=utf-8", envelope, true},
		{"a JSON type by its suffix, in any case", 401, "Application/Problem+JSON", envelope, true},
		{"the envelope as text", 401, "text/plain; charset=utf-8", envelope, false},
		{"the envelope without a content type", 401, "", envelope, false},
		{"a status below 400", 302, "application/json", envelope, false},
		{"a code that is not of Sous", 401, "application/json", `{"error":{"code":"MINE","message":"my own"}}`, false},
		{"a body that is no envelope", 401, "application/json", `{"error":"log in to this app"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tokens := &refresher{}
			h := newHarness(t, func(w http.ResponseWriter, _ request) {
				// A nil value keeps the server from guessing the type.
				w.Header()["Content-Type"] = nil
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}, func(o *Options) { o.TokenSource = tokens })
			resp, err := h.c.Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "prod", Method: http.MethodPost})
			requests, refreshes := len(h.requests()), tokens.refreshes.Load()
			if tc.gateways {
				// The gateway's own 401 renews the token once, and the
				// request is sent once more.
				if ErrorCodeOf(err) != api.CodeAuthnExpiredToken || StatusOf(err) != tc.status || requests != 2 || refreshes != 1 {
					t.Fatalf("%+v, %v after %d requests and %d renewals", resp, err, requests, refreshes)
				}
				return
			}
			if err != nil || resp.StatusCode != tc.status || string(resp.Body) != tc.body || requests != 1 || refreshes != 0 {
				t.Fatalf("%+v, %v after %d requests and %d renewals", resp, err, requests, refreshes)
			}
		})
	}
}

// The mark means something on the answers of the gateway alone.
func TestTheControlPlaneIgnoresTheMark(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		w.Header().Set("X-CS-Answer-From", "function")
		writeError(w, http.StatusNotFound, "CS_NOT_FOUND", "no")
	})
	if _, err := h.c.Activations.Get(context.Background(), "act-1"); !IsNotFound(err) {
		t.Errorf("error %v", err)
	}
}

// A request through the gateway is repeated when it carries a key, whatever
// its method, or when it is a GET or a HEAD; never a PUT, PATCH, DELETE or
// POST without a key, which reach a function that may not be idempotent. It
// is repeated after the gateway's own 429 or 503, in the error envelope,
// never after a status of the function.
func TestHTTPRetriesOnlyWhatCannotRunTwice(t *testing.T) {
	const refusal = `{"error":{"code":"CS_CONCURRENCY_LIMIT","message":"full"}}`
	for _, tc := range []struct {
		method   string
		key      bool
		status   int
		body     string
		requests int
	}{
		{http.MethodGet, false, 503, refusal, 2},
		{http.MethodGet, false, 429, refusal, 2},
		{http.MethodPost, false, 503, refusal, 1},
		{http.MethodPut, false, 503, refusal, 1},
		{http.MethodPatch, false, 429, refusal, 1},
		{http.MethodDelete, false, 503, refusal, 1},
		{http.MethodPost, true, 503, refusal, 2},
		{http.MethodPut, true, 429, refusal, 2},
		{http.MethodPatch, true, 503, refusal, 2},
		{http.MethodDelete, true, 503, refusal, 2},
		// The function's own status is its answer.
		{http.MethodGet, false, 503, "busy", 1},
		{http.MethodPost, true, 429, `{"error":"slow down"}`, 1},
		// A HEAD answer has no body to tell the gateway from the function.
		{http.MethodHead, false, 503, refusal, 1},
		// Never after 500 or 504, keyed or not.
		{http.MethodGet, true, 500, `{"error":{"code":"CS_RUNTIME_EXCEPTION","message":"boom"}}`, 1},
		{http.MethodGet, true, 504, `{"error":{"code":"CS_RUNTIME_TIMEOUT","message":"late"}}`, 1},
	} {
		name := fmt.Sprintf("%s, key %t, %d %s", tc.method, tc.key, tc.status, tc.body)
		t.Run(name, func(t *testing.T) {
			var n atomic.Int32
			control, gw := gateway(t, func(w http.ResponseWriter, _ request) {
				if n.Add(1) > 1 {
					_, _ = w.Write([]byte("done"))
					return
				}
				// The gateway answers its own errors in JSON.
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			var opts []CallOption
			if tc.key {
				opts = append(opts, IdempotencyKey(key))
			}
			_, _ = control.c.Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "prod", Method: tc.method}, opts...)
			if got := len(gw.requests()); got != tc.requests {
				t.Errorf("%d requests, want %d", got, tc.requests)
			}
		})
	}
}

// After a network failure without an answer, the same rule holds.
func TestHTTPRetriesANetworkFailureOnlyWhenItCannotRunTwice(t *testing.T) {
	for _, tc := range []struct {
		method   string
		key      bool
		requests int32
	}{
		{http.MethodGet, false, 2},
		{http.MethodHead, false, 2},
		{http.MethodPut, false, 1},
		{http.MethodDelete, false, 1},
		{http.MethodPost, false, 1},
		{http.MethodPatch, true, 2},
		{http.MethodPost, true, 2},
	} {
		t.Run(fmt.Sprintf("%s, key %t", tc.method, tc.key), func(t *testing.T) {
			var sent atomic.Int32
			h := newHarness(t, nil, func(o *Options) { o.HTTPClient = &http.Client{Transport: flakyTransport(&sent)} })
			var opts []CallOption
			if tc.key {
				opts = append(opts, IdempotencyKey(key))
			}
			_, err := h.c.Invocations.HTTP(context.Background(), WebRequest{Function: "fn", Ref: "prod", Method: tc.method}, opts...)
			if sent.Load() != tc.requests {
				t.Errorf("%d requests, want %d", sent.Load(), tc.requests)
			}
			if (tc.requests == 1) != (err != nil) {
				t.Errorf("error %v", err)
			}
		})
	}
}

// The rule of the gateway is its own: a PUT or DELETE of the control plane is
// repeated without a key.
func TestTheControlPlaneRepeatsPUTAndDELETE(t *testing.T) {
	for _, tc := range []struct {
		method string
		web    bool
		want   bool
	}{
		{http.MethodPut, false, true},
		{http.MethodDelete, false, true},
		{http.MethodGet, false, true},
		{http.MethodPost, false, false},
		{http.MethodPut, true, false},
		{http.MethodDelete, true, false},
		{http.MethodGet, true, true},
		{http.MethodHead, true, true},
		{http.MethodOptions, true, false},
	} {
		if got := repeatable(tc.method, "", tc.web); got != tc.want {
			t.Errorf("repeatable(%s, no key, web %t) = %t", tc.method, tc.web, got)
		}
		if !repeatable(tc.method, key, tc.web) {
			t.Errorf("repeatable(%s, a key, web %t) = false", tc.method, tc.web)
		}
	}
}

// A request without a function or a reference is not sent, nor one whose
// function, reference or path holds a segment "." or "..", which a URL would
// resolve to another route.
func TestHTTPNeedsAFunctionAndARef(t *testing.T) {
	control, gw := gateway(t, nil)
	for _, req := range []WebRequest{
		{Ref: "prod"},
		{Function: "fn"},
		{Function: "..", Ref: "prod"},
		{Function: "fn", Ref: "."},
		{Function: "fn", Ref: "prod", Path: "orders/../../other/prod"},
		{Function: "fn", Ref: "prod", Path: "/./orders"},
		{Function: "fn", Ref: "prod", Path: "orders/.."},
	} {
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
