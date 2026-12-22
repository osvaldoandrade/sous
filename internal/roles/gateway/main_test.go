package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

func gatewayRequest(method, path, body string, params map[string]string, principal *authz.Principal) *http.Request {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	routeCtx := chi.NewRouteContext()
	for k, v := range params {
		routeCtx.URLParams.Add(k, v)
	}
	ctx := context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx)
	ctx = observability.WithRequestID(ctx, "req_test")
	if principal != nil {
		ctx = authz.WithPrincipal(ctx, *principal)
	}
	return req.WithContext(ctx)
}

func decodeError(t *testing.T, body []byte) httpx.ErrorEnvelope {
	t.Helper()
	var env httpx.ErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("invalid error response: %v body=%s", err, string(body))
	}
	return env
}

func TestHelpers(t *testing.T) {
	headers := flattenHeaders(http.Header{"X-Test": {"a", "b"}, "Empty": {}})
	if headers["x-test"] != "a,b" {
		t.Fatalf("flattenHeaders result: %#v", headers)
	}
	if _, ok := headers["empty"]; ok {
		t.Fatalf("flattenHeaders should skip empty header values: %#v", headers)
	}

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("abcdef"))
	out, err := readBoundedBody(req, 6)
	if err != nil || string(out) != "abcdef" {
		t.Fatalf("readBoundedBody exact size failed: %v %q", err, string(out))
	}
	req = httptest.NewRequest(http.MethodPost, "/", strings.NewReader("abcdef"))
	if _, err := readBoundedBody(req, 5); err == nil {
		t.Fatal("readBoundedBody should fail when body is too large")
	}
	req = httptest.NewRequest(http.MethodPost, "/", strings.NewReader("ok"))
	out, err = readBoundedBody(req, 0)
	if err != nil || string(out) != "ok" {
		t.Fatalf("readBoundedBody default max failed: %v %q", err, string(out))
	}

	if got := applyDefaultLimit(0, 10); got != 10 {
		t.Fatalf("applyDefaultLimit default=%d", got)
	}
	if got := applyDefaultLimit(5, 10); got != 5 {
		t.Fatalf("applyDefaultLimit explicit=%d", got)
	}
	if got := estimateHeaderBytes(http.Header{"X-A": {"1"}, "X-B": {"2", "3"}}); got <= 0 {
		t.Fatalf("estimateHeaderBytes=%d", got)
	}
}

func TestInvokeHTTPAuthzFailures(t *testing.T) {
	s := &server{cfg: config.Config{}, store: &testutil.FakePersistence{}, broker: &testutil.FakeMessaging{}}

	w := httptest.NewRecorder()
	req := gatewayRequest(http.MethodPost, "/x", `{}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
	}, nil)
	s.invokeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("missing principal status = %d", w.Code)
	}

	principal := &authz.Principal{Sub: "u1", Tenant: "t1", Roles: []string{"x"}}
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/x", `{}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
	}, principal)
	s.invokeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("action denied status = %d", w.Code)
	}
	env := decodeError(t, w.Body.Bytes())
	if env.Error.Code != cserrors.CSAuthzDenied {
		t.Fatalf("unexpected code: %+v", env)
	}

	principal = &authz.Principal{Sub: "u1", Tenant: "other", Roles: []string{"cs:function:invoke:http"}}
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/x", `{}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
	}, principal)
	s.invokeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("tenant mismatch status = %d", w.Code)
	}
	env = decodeError(t, w.Body.Bytes())
	if env.Error.Code != cserrors.CSAuthzResourceMis {
		t.Fatalf("unexpected code: %+v", env)
	}
}

func TestInvokeHTTPSuccessAndErrorPaths(t *testing.T) {
	var capturedInvocation domain.InvocationRequest
	persistence := &testutil.FakePersistence{
		ResolveVersionFn: func(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error) {
			_ = ctx
			if alias == "bad" {
				return 0, cserrors.New(cserrors.CSValidationFailed, "bad alias")
			}
			return 3, nil
		},
		GetVersionFn: func(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error) {
			_ = ctx
			_ = tenant
			_ = namespace
			_ = function
			_ = version
			return domain.Version{
				Config: domain.VersionConfig{
					TimeoutMS: 50,
					Authz: domain.VersionAuthz{
						InvokeHTTPRoles: []string{"role:invoke"},
					},
				},
			}, nil
		},
	}
	// The function runs through the invoker, and nothing goes to the queue.
	messaging := &testutil.FakeMessaging{
		PublishInvocationFn: func(ctx context.Context, req domain.InvocationRequest) error {
			_ = ctx
			t.Errorf("the gateway queued the invocation: %+v", req)
			return nil
		},
	}
	invoker := invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		_ = ctx
		capturedInvocation = req
		if req.Ref.Function != "f1" || req.Ref.Version != 3 {
			t.Fatalf("unexpected invocation: %+v", req)
		}
		return domain.InvocationResult{
			ActivationID: "act_1",
			RequestID:    req.RequestID,
			Status:       "success",
			Result: &domain.FunctionResponse{
				StatusCode:      201,
				Headers:         map[string]string{"x-test": "ok"},
				Body:            base64.StdEncoding.EncodeToString([]byte("hello")),
				IsBase64Encoded: true,
			},
		}, nil
	})
	cfg := config.Config{}
	cfg.CSHTTPGateway.Limits.MaxBodyBytes = 1024
	s := &server{cfg: cfg, store: persistence, broker: messaging, invoker: invoker}

	principal := &authz.Principal{
		Sub:    "u1",
		Tenant: "t1",
		Roles:  []string{"cs:function:invoke:http", "role:invoke"},
	}

	w := httptest.NewRecorder()
	req := gatewayRequest(http.MethodPost, "/v1/web/t1/n1/f1/prod", `{"ok":true}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
	}, principal)
	req.Header.Set("X-Custom", "value")
	req.Header.Set("Authorization", "Bearer the-callers-token")
	s.invokeHTTP(w, req)
	if w.Code != 201 {
		t.Fatalf("status = %d body=%s", w.Code, w.Body.String())
	}
	if w.Header().Get("x-test") != "ok" {
		t.Fatalf("missing result header: %#v", w.Header())
	}
	if w.Body.String() != "hello" {
		t.Fatalf("unexpected decoded body: %q", w.Body.String())
	}
	if capturedInvocation.ActivationID == "" || capturedInvocation.RequestID == "" || capturedInvocation.Namespace != "n1" || capturedInvocation.Tenant != "t1" {
		t.Fatalf("invocation = %+v", capturedInvocation)
	}
	if capturedInvocation.Trigger.Type != "http" {
		t.Fatalf("trigger type mismatch: %+v", capturedInvocation.Trigger)
	}
	event, ok := capturedInvocation.Event.(map[string]any)
	if !ok {
		t.Fatalf("event type mismatch: %#v", capturedInvocation.Event)
	}
	if event["rawQueryString"] != "" || event["isBase64Encoded"] != true {
		t.Fatalf("event mapping mismatch: %+v", event)
	}
	if headers, ok := event["headers"].(map[string]string); !ok || headers["x-custom"] != "value" {
		t.Fatalf("event headers mismatch: %#v", event["headers"])
	}
	// The function's author must not get the token of whoever calls it, and
	// the token must not travel to the invoker with the invocation.
	if raw, err := json.Marshal(capturedInvocation); err != nil || strings.Contains(string(raw), "the-callers-token") {
		t.Fatalf("the invocation carries the caller's token (err %v): %s", err, raw)
	}
	encodedBody, _ := event["body"].(string)
	decodedBody, err := base64.StdEncoding.DecodeString(encodedBody)
	if err != nil || string(decodedBody) != `{"ok":true}` {
		t.Fatalf("event body decode mismatch err=%v body=%q", err, string(decodedBody))
	}

	// ResolveVersion failure path.
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/v1/web/t1/n1/f1/bad", `{}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "bad",
	}, principal)
	s.invokeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected validation failure status, got %d body=%s", w.Code, w.Body.String())
	}

	// Invoker returns result without payload -> runtime exception.
	s.invoker = invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		_ = ctx
		return domain.InvocationResult{
			RequestID: req.RequestID,
			Status:    "error",
			Error:     &domain.InvocationError{Message: "boom"},
		}, nil
	})
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/v1/web/t1/n1/f1/prod", `{}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
	}, principal)
	s.invokeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected runtime error status, got %d body=%s", w.Code, w.Body.String())
	}
	if env := decodeError(t, w.Body.Bytes()); env.Error.Code != cserrors.CSRuntimeException || env.Error.Message != "boom" {
		t.Fatalf("unexpected runtime error envelope: %+v", env)
	}

	// A function stopped at its deadline or at its memory limit is told
	// apart from one that threw.
	for want, failure := range map[cserrors.Code]domain.InvocationResult{
		cserrors.CSRuntimeTimeout:   {Status: "timeout", Error: &domain.InvocationError{Type: "Timeout", Message: "runtime timeout"}},
		cserrors.CSRuntimeMemory:    {Status: "error", Error: &domain.InvocationError{Type: "MemoryLimitExceeded", Message: "over its limit"}},
		cserrors.CSRuntimeException: {Status: "error", Error: &domain.InvocationError{Type: "StackOverflow", Message: "too deep"}},
	} {
		s.invoker = invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) { return failure, nil })
		w = httptest.NewRecorder()
		s.invokeHTTP(w, gatewayRequest(http.MethodPost, "/v1/web/t1/n1/f1/prod", `{}`, map[string]string{
			"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
		}, principal))
		// A function stopped at its deadline is a timeout of the gateway.
		wantStatus := http.StatusInternalServerError
		if want == cserrors.CSRuntimeTimeout {
			wantStatus = http.StatusGatewayTimeout
		}
		if env := decodeError(t, w.Body.Bytes()); w.Code != wantStatus || env.Error.Code != want || env.Error.Message != failure.Error.Message {
			t.Fatalf("a function that failed with %s: %d %+v, want %d and the code %s", failure.Error.Type, w.Code, env, wantStatus, want)
		}
	}
}

func TestRunReturnsListenError(t *testing.T) {
	cfg := config.Config{}
	cfg.CSHTTPGateway.HTTP.Addr = ":-1"
	deps := roles.Deps{
		Config: cfg,
		Store:  &testutil.FakePersistence{},
		Broker: &testutil.FakeMessaging{},
		AuthN:  bearer{},
		Invoker: invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
			return domain.InvocationResult{}, nil
		}),
	}

	if err := Run(context.Background(), deps); err == nil {
		t.Fatal("expected listen error for invalid address")
	}
}

func TestInvokeHTTPAdditionalBranches(t *testing.T) {
	store := &testutil.FakePersistence{
		ResolveVersionFn: func(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error) {
			_ = ctx
			if version > 0 {
				return version, nil
			}
			return 1, nil
		},
		GetVersionFn: func(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error) {
			_ = ctx
			return domain.Version{
				Config: domain.VersionConfig{
					TimeoutMS: 50,
					Authz: domain.VersionAuthz{
						InvokeHTTPRoles: []string{"role:required"},
					},
				},
			}, nil
		},
	}
	// A request that is refused must not reach the invoker.
	invoked := 0
	invoker := invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		_ = ctx
		invoked++
		return domain.InvocationResult{
			ActivationID: "a1",
			RequestID:    req.RequestID,
			Status:       "success",
			Result: &domain.FunctionResponse{
				StatusCode:      200,
				Body:            "%%%invalid-base64%%%",
				IsBase64Encoded: true,
			},
		}, nil
	})
	cfg := config.Config{}
	cfg.CSHTTPGateway.Limits.MaxBodyBytes = 2
	s := &server{cfg: cfg, store: store, broker: &testutil.FakeMessaging{}, invoker: invoker}

	// role intersection denied
	w := httptest.NewRecorder()
	req := gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/2", "{}", map[string]string{
		"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "2",
	}, &authz.Principal{
		Sub:    "u1",
		Tenant: "t1",
		Roles:  []string{"cs:function:invoke:http", "role:other"},
	})
	s.invokeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected role-missing forbidden status, got %d", w.Code)
	}

	// body too large branch
	store.GetVersionFn = func(context.Context, string, string, string, int64) (domain.Version, error) {
		return domain.Version{
			Config: domain.VersionConfig{
				TimeoutMS: 50,
				Authz: domain.VersionAuthz{
					InvokeHTTPRoles: []string{"role:required"},
				},
			},
		}, nil
	}
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/2", "12345", map[string]string{
		"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "2",
	}, &authz.Principal{
		Sub:    "u1",
		Tenant: "t1",
		Roles:  []string{"cs:function:invoke:http", "role:required"},
	})
	s.invokeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected body-too-large 413, got %d", w.Code)
	}
	if env := decodeError(t, w.Body.Bytes()); env.Error.Code != cserrors.CSBodyTooLarge {
		t.Fatalf("body-too-large code=%s want=%s", env.Error.Code, cserrors.CSBodyTooLarge)
	}

	// query too large branch
	cfg.CSHTTPGateway.Limits.MaxBodyBytes = 1024
	cfg.CSHTTPGateway.Limits.MaxQueryBytes = 2
	s.cfg = cfg
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/2?a=1234", "{}", map[string]string{
		"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "2",
	}, &authz.Principal{
		Sub:    "u1",
		Tenant: "t1",
		Roles:  []string{"cs:function:invoke:http", "role:required"},
	})
	s.invokeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected query-too-large bad request, got %d", w.Code)
	}
	env := decodeError(t, w.Body.Bytes())
	if env.Error.Code != cserrors.CSValidationFailed {
		t.Fatalf("query-too-large code=%s", env.Error.Code)
	}

	// headers too large branch
	cfg.CSHTTPGateway.Limits.MaxHeaderBytes = 4
	cfg.CSHTTPGateway.Limits.MaxQueryBytes = 1024
	s.cfg = cfg
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/2", "{}", map[string]string{
		"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "2",
	}, &authz.Principal{
		Sub:    "u1",
		Tenant: "t1",
		Roles:  []string{"cs:function:invoke:http", "role:required"},
	})
	req.Header.Set("X-Large", "123456")
	s.invokeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected headers-too-large bad request, got %d", w.Code)
	}
	env = decodeError(t, w.Body.Bytes())
	if env.Error.Code != cserrors.CSValidationFailed {
		t.Fatalf("headers-too-large code=%s", env.Error.Code)
	}

	if invoked != 0 {
		t.Fatalf("refused requests reached the invoker %d times", invoked)
	}

	// invalid base64 in function result should fallback to raw body.
	cfg.CSHTTPGateway.Limits.MaxBodyBytes = 1024
	cfg.CSHTTPGateway.Limits.MaxHeaderBytes = 1024
	cfg.CSHTTPGateway.Limits.MaxQueryBytes = 1024
	s.cfg = cfg
	w = httptest.NewRecorder()
	req = gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/2", "{}", map[string]string{
		"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "2",
	}, &authz.Principal{
		Sub:    "u1",
		Tenant: "t1",
		Roles:  []string{"cs:function:invoke:http", "role:required"},
	})
	s.invokeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected success status, got %d", w.Code)
	}
	if w.Body.String() != "%%%invalid-base64%%%" {
		t.Fatalf("expected fallback raw body write, got %q", w.Body.String())
	}
	if invoked != 1 {
		t.Fatalf("the function ran %d times, want once", invoked)
	}
}

func TestInvokeHTTPErrorContracts(t *testing.T) {
	t.Run("missing principal returns authn invalid token envelope", func(t *testing.T) {
		s := &server{cfg: config.Config{}, store: &testutil.FakePersistence{}, broker: &testutil.FakeMessaging{}}
		w := httptest.NewRecorder()
		req := gatewayRequest(http.MethodPost, "/x", `{}`, map[string]string{
			"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
		}, nil)
		s.invokeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d", w.Code)
		}
		env := decodeError(t, w.Body.Bytes())
		if env.Error.Code != cserrors.CSAuthnInvalidToken {
			t.Fatalf("code=%s", env.Error.Code)
		}
	})

	t.Run("invoke error propagates its code", func(t *testing.T) {
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{
					Config: domain.VersionConfig{
						TimeoutMS: 50,
						Authz: domain.VersionAuthz{
							InvokeHTTPRoles: []string{"role:invoke"},
						},
					},
				}, nil
			},
		}
		// Only a refusal for lack of room tells the client when to come back.
		for _, tc := range []struct {
			code       cserrors.Code
			status     int
			retryAfter string
		}{
			{cserrors.CSInvokerUnavailable, http.StatusServiceUnavailable, ""},
			{cserrors.CSConcurrencyLimit, http.StatusTooManyRequests, "1"},
		} {
			invoker := invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
				_ = ctx
				_ = req
				return domain.InvocationResult{}, cserrors.New(tc.code, "the function did not run")
			})
			cfg := config.Config{}
			cfg.CSHTTPGateway.Limits.MaxBodyBytes = 1024
			s := &server{cfg: cfg, store: store, broker: &testutil.FakeMessaging{}, invoker: invoker}
			w := httptest.NewRecorder()
			req := gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/prod", "{}", map[string]string{
				"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "prod",
			}, &authz.Principal{
				Sub:    "u1",
				Tenant: "t1",
				Roles:  []string{"cs:function:invoke:http", "role:invoke"},
			})
			s.invokeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("%s: status=%d body=%s", tc.code, w.Code, w.Body.String())
			}
			env := decodeError(t, w.Body.Bytes())
			if env.Error.Code != tc.code {
				t.Fatalf("code=%s want=%s", env.Error.Code, tc.code)
			}
			if got := w.Header().Get("Retry-After"); got != tc.retryAfter {
				t.Fatalf("%s: Retry-After=%q want=%q", tc.code, got, tc.retryAfter)
			}
		}
	})

	t.Run("missing function result envelope", func(t *testing.T) {
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{
					Config: domain.VersionConfig{
						TimeoutMS: 50,
						Authz: domain.VersionAuthz{
							InvokeHTTPRoles: []string{"role:invoke"},
						},
					},
				}, nil
			},
		}
		invoker := invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
			_ = ctx
			return domain.InvocationResult{RequestID: req.RequestID, Status: "error"}, nil
		})
		cfg := config.Config{}
		cfg.CSHTTPGateway.Limits.MaxBodyBytes = 1024
		s := &server{cfg: cfg, store: store, broker: &testutil.FakeMessaging{}, invoker: invoker}
		w := httptest.NewRecorder()
		req := gatewayRequest(http.MethodPost, "/v1/web/t1/ns1/f1/prod", "{}", map[string]string{
			"tenant": "t1", "namespace": "ns1", "function": "f1", "ref": "prod",
		}, &authz.Principal{
			Sub:    "u1",
			Tenant: "t1",
			Roles:  []string{"cs:function:invoke:http", "role:invoke"},
		})
		s.invokeHTTP(w, req)
		if w.Code != http.StatusInternalServerError {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		env := decodeError(t, w.Body.Bytes())
		if env.Error.Code != cserrors.CSRuntimeException {
			t.Fatalf("code=%s", env.Error.Code)
		}
		if env.Error.Message != "missing function result" {
			t.Fatalf("message=%q", env.Error.Message)
		}
	})
}

// A principal without a tenant must not be able to invoke functions of
// every tenant.
func TestInvokeHTTPRejectsPrincipalWithoutTenant(t *testing.T) {
	s := &server{cfg: config.Config{}, store: &testutil.FakePersistence{}, broker: &testutil.FakeMessaging{}}
	principal := &authz.Principal{Sub: "u1", Roles: []string{"role:admin", "cs:function:invoke:http"}}
	w := httptest.NewRecorder()
	req := gatewayRequest(http.MethodPost, "/x", `{}`, map[string]string{
		"tenant": "t1", "namespace": "n1", "function": "f1", "ref": "prod",
	}, principal)
	s.invokeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("status = %d body=%s", w.Code, w.Body.String())
	}
	if env := decodeError(t, w.Body.Bytes()); env.Error.Code != cserrors.CSAuthzResourceMis {
		t.Fatalf("unexpected code: %+v", env)
	}
}

// The gateway is ready when it can reach the storage, which every call it
// serves reads. Its calls never touch the queue, whose callers do not wait:
// an outage of the queue must not take the gateway out of the load balancer.
func TestReadyNeedsTheStorageOnly(t *testing.T) {
	down := cserrors.New(cserrors.CSCodeQUnavailable, "down")
	for name, tc := range map[string]struct {
		store, queue error
		want         int
	}{
		"both":            {nil, nil, http.StatusOK},
		"no storage":      {cserrors.New(cserrors.CSStorageUnavailable, "down"), nil, http.StatusServiceUnavailable},
		"no queue":        {nil, down, http.StatusOK},
		"neither of them": {cserrors.New(cserrors.CSStorageUnavailable, "down"), down, http.StatusServiceUnavailable},
	} {
		s := &server{
			store:  &testutil.FakePersistence{PingFn: func(context.Context) error { return tc.store }},
			broker: &testutil.FakeMessaging{PingFn: func(context.Context) error { return tc.queue }},
		}
		w := httptest.NewRecorder()
		s.readyz(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if w.Code != tc.want {
			t.Errorf("%s: status=%d, want %d", name, w.Code, tc.want)
		}
	}
}
