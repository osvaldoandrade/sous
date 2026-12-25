package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// A name holding a slash, a question mark, a hash, dots or a colon reaches the
// server as one segment of the path, and never as another route.
func TestEveryPathSegmentIsEscaped(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"plain", "plain"},
		{"a/b", "a%2Fb"},
		{"a?b", "a%3Fb"},
		{"a#b", "a%23b"},
		{"...", "..."},
		{"x:invoke", "x%3Ainvoke"},
		{"a b", "a%20b"},
		{"a%2Fb", "a%252Fb"},
		{"../../../healthz", "..%2F..%2F..%2Fhealthz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, ok(api.FunctionDetail{}))
			if _, err := h.c.Functions.Get(context.Background(), tc.name); err != nil {
				t.Fatal(err)
			}
			if got, want := h.only().Path, "/v1/tenants/acme/namespaces/payments/functions/"+tc.want; got != want {
				t.Errorf("path %s, want %s", got, want)
			}
		})
	}
}

func TestTheTenantAndTheNamespaceAreEscapedToo(t *testing.T) {
	h := newHarness(t, ok(api.List[api.Function]{}), func(o *Options) { o.Tenant, o.Namespace = "a/b", "c?d" })
	if _, err := h.c.Functions.ListPage(context.Background(), ListOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := h.only().Path; got != "/v1/tenants/a%2Fb/namespaces/c%3Fd/functions" {
		t.Errorf("path %s", got)
	}
}

// A name that is empty, "." or ".." is no segment of a path: a URL resolves
// the dots, escaped or not, so the call would reach another route. It is
// refused before anything is sent.
func TestACallWithANameThatIsNoSegmentIsNotSent(t *testing.T) {
	h := newHarness(t, ok(api.FunctionDetail{}))
	ctx := context.Background()
	for _, name := range []string{"", ".", ".."} {
		if _, err := h.c.Functions.Get(ctx, name); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("the function %q: %v", name, err)
		}
		if _, err := h.c.Aliases.Get(ctx, "fn", name); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("the alias %q: %v", name, err)
		}
		if _, err := h.c.Activations.Get(ctx, name); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("the activation %q: %v", name, err)
		}
	}
	for _, dots := range []string{".", ".."} {
		if _, err := h.c.WithTenant(dots).Functions.Get(ctx, "fn"); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("the tenant %q: %v", dots, err)
		}
		if _, err := h.c.WithNamespace(dots).Functions.Get(ctx, "fn"); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("the namespace %q: %v", dots, err)
		}
	}
	if _, err := h.c.WithTenant("").Functions.Get(ctx, "fn"); !errors.Is(err, ErrNoTenant) {
		t.Errorf("no tenant: %v", err)
	}
	if _, err := h.c.WithNamespace("").Functions.Get(ctx, "fn"); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("no namespace: %v", err)
	}
	if _, err := h.c.Versions.Get(ctx, "fn", 0); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("version 0: %v", err)
	}
	if got := h.requests(); len(got) != 0 {
		t.Errorf("the server got %d requests", len(got))
	}
}

func TestEveryCallCarriesItsHeaders(t *testing.T) {
	h := newHarness(t, ok(api.Function{}), func(o *Options) {
		o.TokenSource = StaticToken("tok")
		o.UserAgent = "cs/1.2.3"
	})
	_, err := h.c.Functions.Create(context.Background(), api.CreateFunctionRequest{Name: "fn"},
		IdempotencyKey("key-12345678"), RequestID("req-42"), Header("X-Extra", "yes"))
	if err != nil {
		t.Fatal(err)
	}
	got := h.only()
	for header, want := range map[string]string{
		"Authorization":   "Bearer tok",
		"User-Agent":      "cs/1.2.3 sous-go/" + Version(),
		"Accept":          "application/json",
		"Content-Type":    "application/json",
		"Idempotency-Key": "key-12345678",
		"X-Request-Id":    "req-42",
		"X-Extra":         "yes",
	} {
		if v := got.Header.Get(header); v != want {
			t.Errorf("%s: %q, want %q", header, v, want)
		}
	}
	if !jsonEqual(t, got.Body, `{"name":"fn","runtime":"","entry":"","handler":""}`) {
		t.Errorf("body %s", got.Body)
	}
}

// A request id that is empty or blank asks for none, and the server makes
// one; one with a character that a header cannot hold is refused before
// anything is sent, as in the TypeScript and Rust SDKs.
func TestARequestIDIsSentOnlyWhenAHeaderHoldsIt(t *testing.T) {
	for _, id := range []string{"", "  \t"} {
		h := newHarness(t, ok(api.Function{}))
		if _, err := h.c.Functions.Get(context.Background(), "fn", RequestID(id)); err != nil {
			t.Fatalf("request id %q: %v", id, err)
		}
		if got := h.only().Header.Values("X-Request-Id"); len(got) != 0 {
			t.Errorf("request id %q sent X-Request-Id %q", id, got)
		}
	}
	for _, id := range []string{"req\n42", "req\x7f", "réq-42"} {
		h := newHarness(t, ok(api.Function{}))
		_, err := h.c.Functions.Get(context.Background(), "fn", RequestID(id))
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("request id %q: error %v, want ErrInvalidArgument", id, err)
		}
		if got := h.requests(); len(got) != 0 {
			t.Errorf("request id %q: %d requests, want none", id, len(got))
		}
	}
	h := newHarness(t, ok(api.Function{}))
	if _, err := h.c.Functions.Get(context.Background(), "fn", RequestID("req 42\tb")); err != nil {
		t.Fatal(err)
	}
	if got := h.only().Header.Get("X-Request-Id"); got != "req 42\tb" {
		t.Errorf("X-Request-Id %q", got)
	}
}

func TestACallWithoutATokenSourceSendsNoAuthorization(t *testing.T) {
	h := newHarness(t, ok(api.Whoami{}))
	if _, err := h.c.Auth.Whoami(context.Background()); err != nil {
		t.Fatal(err)
	}
	if v := h.only().Header.Get("Authorization"); v != "" {
		t.Errorf("Authorization %q", v)
	}
	if ua := h.only().Header.Get("User-Agent"); ua != "sous-go/"+Version() {
		t.Errorf("User-Agent %q", ua)
	}
}

// failingSource is a token source that cannot give a token.
type failingSource struct{}

func (failingSource) Token(context.Context) (string, error) { return "", errors.New("no token") }

// The routes that need no token are called without asking for one, so that a
// client reaches them while the identity provider is down.
func TestPublicCallsAskForNoToken(t *testing.T) {
	h := newHarness(t, ok(api.Status{Status: api.StatusOK}), func(o *Options) { o.TokenSource = failingSource{} })
	ctx := context.Background()
	if _, err := h.c.Health.Live(ctx); err != nil {
		t.Errorf("Health.Live: %v", err)
	}
	if _, err := h.c.Health.Ready(ctx); err != nil {
		t.Errorf("Health.Ready: %v", err)
	}
	if _, err := h.c.Info.Get(ctx); err != nil {
		t.Errorf("Info.Get: %v", err)
	}
	if _, err := h.c.Auth.Provider(ctx); err != nil {
		t.Errorf("Auth.Provider: %v", err)
	}
	if _, err := h.c.Auth.Whoami(ctx); err == nil || !strings.Contains(err.Error(), "no token") {
		t.Errorf("Auth.Whoami needs a token: %v", err)
	}
}

// answers returns a handler that answers the requests in turn with statuses,
// the last one again after the others; an error status comes with an error
// envelope and retryAfter.
func answers(retryAfter string, statuses ...int) func(http.ResponseWriter, request) {
	var n atomic.Int32
	return func(w http.ResponseWriter, _ request) {
		i := int(n.Add(1)) - 1
		status := statuses[min(i, len(statuses)-1)]
		if status < 300 {
			writeJSON(w, status, api.Status{Status: "ok"})
			return
		}
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		writeError(w, status, "CS_TEST", "status "+http.StatusText(status))
	}
}

func TestTheRetryPolicy(t *testing.T) {
	type call func(c *Client) error
	get := func(c *Client) error { _, err := c.Schedules.Get(context.Background(), "nightly"); return err }
	put := func(c *Client) error {
		_, err := c.Aliases.Set(context.Background(), "fn", "prod", 1)
		return err
	}
	del := func(c *Client) error { return c.Schedules.Delete(context.Background(), "nightly") }
	post := func(c *Client) error {
		_, err := c.Schedules.Create(context.Background(), api.CreateScheduleRequest{Name: "nightly"})
		return err
	}
	keyed := func(c *Client) error {
		_, err := c.Schedules.Create(context.Background(), api.CreateScheduleRequest{Name: "nightly"}, IdempotencyKey("key-12345678"))
		return err
	}
	rotate := func(c *Client) error {
		_, err := c.SigningKeys.Rotate(context.Background(), IdempotencyKey("key-12345678"))
		return err
	}
	for _, tc := range []struct {
		name       string
		call       call
		policy     RetryPolicy
		retryAfter string
		statuses   []int
		requests   int
		waits      []time.Duration
		status     int
	}{
		{name: "a GET after 503", call: get, statuses: []int{503, 200}, requests: 2, waits: []time.Duration{100 * time.Millisecond}},
		{name: "a GET after 429, waiting for Retry-After", call: get, retryAfter: "3", statuses: []int{429, 200}, requests: 2, waits: []time.Duration{3 * time.Second}},
		{name: "a PUT after 503 twice", call: put, statuses: []int{503, 503, 200}, requests: 3, waits: []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}},
		{name: "a DELETE after 429", call: del, statuses: []int{429, 204}, requests: 2, waits: []time.Duration{100 * time.Millisecond}},
		{name: "a keyed POST after 503", call: keyed, statuses: []int{503, 201}, requests: 2, waits: []time.Duration{100 * time.Millisecond}},
		{name: "3 attempts at most", call: get, retryAfter: "1", statuses: []int{429}, requests: 3, waits: []time.Duration{time.Second, time.Second}, status: 429},
		{name: "a policy of 1 attempt", call: get, policy: RetryPolicy{MaxAttempts: 1}, statuses: []int{503, 200}, requests: 1, status: 503},
		{
			name: "a policy of 5 attempts", call: get, policy: RetryPolicy{MaxAttempts: 5}, statuses: []int{503}, requests: 5, status: 503,
			waits: []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond},
		},
		{
			name: "a backoff up to MaxDelay", call: get, policy: RetryPolicy{MaxAttempts: 4, BaseDelay: time.Second, MaxDelay: 2 * time.Second}, statuses: []int{503}, requests: 4, status: 503,
			waits: []time.Duration{500 * time.Millisecond, time.Second, time.Second},
		},
		{name: "a Retry-After longer than MaxDelay", call: get, retryAfter: "120", statuses: []int{429, 200}, requests: 1, status: 429},
		{name: "not after 500", call: get, statuses: []int{500, 200}, requests: 1, status: 500},
		{name: "not after 504", call: get, statuses: []int{504, 200}, requests: 1, status: 504},
		{name: "not after 400", call: get, statuses: []int{400, 200}, requests: 1, status: 400},
		{name: "not a POST without a key", call: post, statuses: []int{503, 201}, requests: 1, status: 503},
		{name: "not a rotation, whatever its key", call: rotate, statuses: []int{503, 200}, requests: 1, status: 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, answers(tc.retryAfter, tc.statuses...), func(o *Options) { o.Retry = tc.policy })
			err := tc.call(h.c)
			if got := len(h.requests()); got != tc.requests {
				t.Errorf("%d requests, want %d", got, tc.requests)
			}
			if got := h.waits(); !equalDurations(got, tc.waits) {
				t.Errorf("waits %v, want %v", got, tc.waits)
			}
			if tc.status == 0 {
				if err != nil {
					t.Fatalf("error %v", err)
				}
				return
			}
			if StatusOf(err) != tc.status {
				t.Fatalf("error %v, want status %d", err, tc.status)
			}
		})
	}
}

func equalDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestTheRepeatedPOSTCarriesTheSameKey(t *testing.T) {
	h := newHarness(t, answers("", 503, 201))
	if _, err := h.c.Functions.Create(context.Background(), api.CreateFunctionRequest{Name: "fn"}, IdempotencyKey("key-12345678")); err != nil {
		t.Fatal(err)
	}
	got := h.requests()
	if len(got) != 2 {
		t.Fatalf("%d requests", len(got))
	}
	for _, r := range got {
		if r.Header.Get("Idempotency-Key") != "key-12345678" || !jsonEqual(t, r.Body, `{"name":"fn","runtime":"","entry":"","handler":""}`) {
			t.Errorf("request %+v", r)
		}
	}
}

// The server takes a blank key for none, so a repeated POST could do its work
// twice. A PUT of the control plane is as repeatable as it is without a key.
func TestABlankKeyIsNone(t *testing.T) {
	for _, blank := range []string{"", " ", " \t "} {
		for _, tc := range []struct {
			name     string
			call     func(c *Client) error
			requests int
		}{
			{"a POST", func(c *Client) error {
				_, err := c.Functions.Create(context.Background(), api.CreateFunctionRequest{Name: "fn"}, IdempotencyKey(blank))
				return err
			}, 1},
			{"a POST through the gateway", func(c *Client) error {
				_, err := c.Invocations.HTTP(context.Background(), WebRequest{Method: http.MethodPost, Function: "fn", Ref: "prod"}, IdempotencyKey(blank))
				return err
			}, 1},
			{"a PUT", func(c *Client) error {
				_, err := c.Aliases.Set(context.Background(), "fn", "prod", 1, IdempotencyKey(blank))
				return err
			}, 3},
		} {
			t.Run(fmt.Sprintf("%s, key %q", tc.name, blank), func(t *testing.T) {
				h := newHarness(t, answers("", 503))
				if err := tc.call(h.c); StatusOf(err) != 503 {
					t.Errorf("error %v, want status 503", err)
				}
				got := h.requests()
				if len(got) != tc.requests {
					t.Errorf("%d requests, want %d", len(got), tc.requests)
				}
				for _, r := range got {
					if keys := r.Header.Values("Idempotency-Key"); len(keys) != 0 {
						t.Errorf("sent the keys %q", keys)
					}
				}
			})
		}
	}
}

func TestNoRetryWaitsPastTheDeadline(t *testing.T) {
	h := newHarness(t, answers("10", 429, 200))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := h.c.Schedules.Get(ctx, "nightly")
	if !IsRateLimited(err) || len(h.requests()) != 1 {
		t.Fatalf("error %v after %d requests", err, len(h.requests()))
	}
	if apiErr, _ := AsAPIError(err); apiErr.RetryAfter != 10*time.Second {
		t.Errorf("RetryAfter %v", apiErr.RetryAfter)
	}
}

// roundTripper is an http.RoundTripper of a function.
type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// flakyTransport fails the first request it sends with a network error, and
// answers the others with 200.
func flakyTransport(sent *atomic.Int32) roundTripper {
	return func(r *http.Request) (*http.Response, error) {
		if sent.Add(1) == 1 {
			return nil, errors.New("connection reset by peer")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"name":"nightly"}`)), Request: r}, nil
	}
}

func TestANetworkFailureIsRetriedWhenTheCallIsRepeatable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		call     func(c *Client) error
		requests int32
	}{
		{"a GET", func(c *Client) error { _, err := c.Schedules.Get(context.Background(), "nightly"); return err }, 2},
		{"a keyed POST", func(c *Client) error {
			_, err := c.Schedules.Create(context.Background(), api.CreateScheduleRequest{}, IdempotencyKey("key-12345678"))
			return err
		}, 2},
		{"a POST", func(c *Client) error {
			_, err := c.Schedules.Create(context.Background(), api.CreateScheduleRequest{})
			return err
		}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent atomic.Int32
			h := newHarness(t, nil, func(o *Options) { o.HTTPClient = &http.Client{Transport: flakyTransport(&sent)} })
			err := tc.call(h.c)
			if sent.Load() != tc.requests {
				t.Errorf("%d requests, want %d", sent.Load(), tc.requests)
			}
			if tc.requests == 1 {
				if err == nil || !strings.Contains(err.Error(), "connection reset") {
					t.Errorf("error %v", err)
				}
				if _, isAPI := AsAPIError(err); isAPI {
					t.Errorf("a network failure became an APIError: %v", err)
				}
			} else if err != nil {
				t.Errorf("error %v", err)
			}
		})
	}
}

// zeros is an endless body of zero bytes.
type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }

// A call that may be repeated is repeated after an attempt that got no
// complete answer: no answer at all, or an answer whose body broke off while
// it was read. An answer longer than the client reads is the final error of
// the call: the same request would get it again.
func TestOnlyAnIncompleteAnswerIsRepeated(t *testing.T) {
	answer := func(r *http.Request, body io.Reader) *http.Response {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(body), Request: r}
	}
	for _, tc := range []struct {
		name     string
		first    func(r *http.Request) (*http.Response, error)
		requests int32
		tooLarge bool
	}{
		{"no answer", func(*http.Request) (*http.Response, error) {
			return nil, errors.New("connection reset by peer")
		}, 2, false},
		{"a body that broke off", func(r *http.Request) (*http.Response, error) {
			return answer(r, io.MultiReader(strings.NewReader(`{"na`), iotest.ErrReader(io.ErrUnexpectedEOF))), nil
		}, 2, false},
		{"an answer longer than the client reads", func(r *http.Request) (*http.Response, error) {
			return answer(r, io.LimitReader(zeros{}, maxAnswerBytes+1)), nil
		}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent atomic.Int32
			h := newHarness(t, nil, func(o *Options) {
				o.HTTPClient = &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
					if sent.Add(1) == 1 {
						return tc.first(r)
					}
					return answer(r, strings.NewReader(`{"name":"nightly"}`)), nil
				})}
			})
			got, err := h.c.Schedules.Get(context.Background(), "nightly")
			if sent.Load() != tc.requests {
				t.Errorf("%d requests, want %d", sent.Load(), tc.requests)
			}
			if tc.tooLarge {
				if !errors.Is(err, ErrAnswerTooLarge) {
					t.Errorf("error %v, want ErrAnswerTooLarge", err)
				}
				return
			}
			if err != nil || got.Name != "nightly" {
				t.Errorf("%+v, %v", got, err)
			}
		})
	}
}

func TestACanceledCallIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var sent atomic.Int32
	h := newHarness(t, nil, func(o *Options) {
		o.HTTPClient = &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
			sent.Add(1)
			cancel()
			return nil, r.Context().Err()
		})}
	})
	_, err := h.c.Schedules.Get(ctx, "nightly")
	if !errors.Is(err, context.Canceled) || sent.Load() != 1 {
		t.Fatalf("error %v after %d requests", err, sent.Load())
	}
}

// refresher is a token source that gives the token old until it is asked to
// refresh it, and new after.
type refresher struct {
	refreshes atomic.Int32
	err       error
}

func (r *refresher) Token(context.Context) (string, error) {
	if r.refreshes.Load() > 0 {
		return "new", nil
	}
	return "old", nil
}

func (r *refresher) Refresh(_ context.Context, refused string) (string, error) {
	if refused != "old" {
		return "", errors.New("refreshed the wrong token " + refused)
	}
	r.refreshes.Add(1)
	return "new", r.err
}

func TestA401RenewsTheTokenOnce(t *testing.T) {
	acceptNew := func(w http.ResponseWriter, r request) {
		if r.Header.Get("Authorization") != "Bearer new" {
			writeError(w, http.StatusUnauthorized, string(api.CodeAuthnExpiredToken), "expired")
			return
		}
		writeJSON(w, http.StatusOK, api.Whoami{Sub: "me"})
	}
	refuseAll := func(w http.ResponseWriter, _ request) {
		writeError(w, http.StatusUnauthorized, string(api.CodeAuthnInvalidToken), "invalid")
	}
	for _, tc := range []struct {
		name      string
		answer    func(http.ResponseWriter, request)
		source    TokenSource
		requests  int
		refreshes int32
		fails     bool
	}{
		{name: "renewed, then accepted", answer: acceptNew, source: &refresher{}, requests: 2, refreshes: 1},
		{name: "renewed, then refused again", answer: refuseAll, source: &refresher{}, requests: 2, refreshes: 1, fails: true},
		{name: "a POST without a key too", answer: acceptNew, source: &refresher{}, requests: 2, refreshes: 1},
		{name: "a source that cannot renew", answer: acceptNew, source: StaticToken("old"), requests: 1, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.answer, func(o *Options) { o.TokenSource = tc.source })
			var err error
			if strings.HasPrefix(tc.name, "a POST") {
				_, err = h.c.Subscriptions.Enable(context.Background(), "orders")
			} else {
				_, err = h.c.Auth.Whoami(context.Background())
			}
			if got := len(h.requests()); got != tc.requests {
				t.Errorf("%d requests, want %d", got, tc.requests)
			}
			if r, ok := tc.source.(*refresher); ok && r.refreshes.Load() != tc.refreshes {
				t.Errorf("%d refreshes, want %d", r.refreshes.Load(), tc.refreshes)
			}
			if tc.fails != (err != nil) {
				t.Fatalf("error %v", err)
			}
			if tc.fails && !IsUnauthorized(err) {
				t.Errorf("error %v is not the 401", err)
			}
			if len(h.waits()) != 0 {
				t.Errorf("waited %v", h.waits())
			}
		})
	}
}

// When the renewal of the token after a 401 fails, the call fails with the
// error of the source alone, wrapped with what the client was doing, as in
// the TypeScript and Rust SDKs: the 401 is why it renewed, not how it ended.
func TestAFailedRenewalIsTheErrorOfTheSource(t *testing.T) {
	renewal := errors.New("the identity provider is down")
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		writeError(w, http.StatusUnauthorized, string(api.CodeAuthnExpiredToken), "expired")
	}, func(o *Options) { o.TokenSource = &refresher{err: renewal} })
	_, err := h.c.Auth.Whoami(context.Background())
	if !errors.Is(err, renewal) || len(h.requests()) != 1 {
		t.Fatalf("error %v after %d requests", err, len(h.requests()))
	}
	if apiErr, ok := AsAPIError(err); ok {
		t.Errorf("the error %q holds the answer %v", err, apiErr)
	}
	if !strings.Contains(err.Error(), "GET /v1/auth/whoami: renew the token: ") {
		t.Errorf("the error %q does not say what the client was doing", err)
	}
}

// closeTracker is a body that records that it was closed and how much was
// read of it.
type closeTracker struct {
	io.Reader
	closed atomic.Bool
}

func (b *closeTracker) Close() error { b.closed.Store(true); return nil }

func TestEveryBodyIsClosed(t *testing.T) {
	for _, status := range []int{200, 404, 503} {
		var bodies []*closeTracker
		h := newHarness(t, nil, func(o *Options) {
			o.Retry = RetryPolicy{MaxAttempts: 1}
			o.HTTPClient = &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
				body := &closeTracker{Reader: strings.NewReader(`{"error":{"code":"CS_NOT_FOUND","message":"x"}}`)}
				bodies = append(bodies, body)
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: body, Request: r}, nil
			})}
		})
		_, _ = h.c.Schedules.Get(context.Background(), "nightly")
		if len(bodies) != 1 || !bodies[0].closed.Load() {
			t.Errorf("status %d: the body was not closed", status)
		}
	}
}

func TestAnAnswerLargerThanTheLimitIsAnError(t *testing.T) {
	if _, err := readBounded(strings.NewReader("12345"), 4); !errors.Is(err, ErrAnswerTooLarge) {
		t.Errorf("5 bytes over a limit of 4: %v", err)
	}
	if raw, err := readBounded(strings.NewReader("1234"), 4); err != nil || string(raw) != "1234" {
		t.Errorf("4 bytes within a limit of 4: %q, %v", raw, err)
	}
}

func TestNewChecksItsOptions(t *testing.T) {
	for _, o := range []Options{
		{},
		{BaseURL: "localhost:8080"},
		{BaseURL: "ftp://example.com"},
		{BaseURL: "http://localhost:8080", GatewayURL: "gateway"},
		{BaseURL: "http://localhost:8080?x=1"},
		{BaseURL: "http://localhost:8080", GatewayURL: "http://localhost:8081/#top"},
	} {
		if _, err := New(o); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("New(%+v): %v", o, err)
		}
	}
	c, err := New(Options{BaseURL: "http://localhost:8080/", Tenant: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	if c.BaseURL() != "http://localhost:8080" || c.GatewayURL() != "http://localhost:8080" || c.Namespace() != DefaultNamespace {
		t.Errorf("base %q, gateway %q, namespace %q", c.BaseURL(), c.GatewayURL(), c.Namespace())
	}
	if c.t.http == http.DefaultClient || c.t.http.Transport == http.DefaultTransport || c.t.http.Transport == nil {
		t.Error("the client uses the HTTP client or the transport of the process")
	}
	if c.t.http.CheckRedirect == nil {
		t.Error("the client's own HTTP client follows redirects")
	}
}

func TestCopiesDifferInOneField(t *testing.T) {
	c, err := New(Options{BaseURL: "http://localhost:8080", Tenant: "acme", Namespace: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	other := c.WithTenant("globex")
	ns := c.WithNamespace("billing")
	if other.Tenant() != "globex" || other.Namespace() != "payments" || ns.Tenant() != "acme" || ns.Namespace() != "billing" {
		t.Errorf("copies %s/%s and %s/%s", other.Tenant(), other.Namespace(), ns.Tenant(), ns.Namespace())
	}
	if c.Tenant() != "acme" || c.Namespace() != "payments" {
		t.Errorf("the original changed to %s/%s", c.Tenant(), c.Namespace())
	}
	if other.t != c.t || ns.t != c.t || ns.Functions.c != ns || other.Logs.c != other {
		t.Error("a copy does not share the transport, or its services call another client")
	}
}
