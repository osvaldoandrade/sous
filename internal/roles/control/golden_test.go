package control

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

var updateGolden = flag.Bool("update-golden", false, "write the answers of the control plane into testdata/golden")

// goldenRequestID is the X-Request-Id every golden request carries, so that
// the answers that echo it do not change from run to run.
const goldenRequestID = "req_golden"

// goldenCase is a request whose whole answer, status, headers and body, is
// kept in testdata/golden/<name>.http. The files were written from the
// answers of the handlers before they wrote public types, so they hold the
// wire format clients already read.
type goldenCase struct {
	name         string
	store        *testutil.FakePersistence
	invoker      invoke.Invoker
	recorder     bool
	method, path string
	body         string
	accept       string
}

const goldenNS = "/v1/tenants/t_abc123/namespaces/ns1"

func goldenCases(t *testing.T) []goldenCase {
	t.Helper()
	return []goldenCase{
		{name: "get-function", method: http.MethodGet, path: goldenNS + "/functions/fn1", store: &testutil.FakePersistence{
			GetFunctionFn:      func(context.Context, string, string, string) (domain.Function, error) { return goldenFunction(), nil },
			ListAliasesFn:      func(context.Context, string, string, string) ([]domain.Alias, error) { return goldenAliases(), nil },
			GetLatestVersionFn: func(context.Context, string, string, string) (domain.Version, error) { return goldenVersion(), nil },
		}},
		{name: "get-function-bare", method: http.MethodGet, path: goldenNS + "/functions/fn1", store: &testutil.FakePersistence{}},
		{name: "list-aliases", method: http.MethodGet, path: goldenNS + "/functions/fn1/aliases", store: &testutil.FakePersistence{
			ListAliasesFn: func(context.Context, string, string, string) ([]domain.Alias, error) { return goldenAliases(), nil },
		}},
		{name: "get-activation", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1", store: &testutil.FakePersistence{
			GetActivationFn: func(context.Context, string, string) (domain.Activation, error) { return goldenActivation(), nil },
		}},
		{name: "get-activation-logs", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1/logs?limit=2", store: goldenLogs()},
		{name: "get-activation-logs-last", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1/logs?cursor=2", store: goldenLogs()},
		{name: "get-activation-logs-ndjson", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1/logs?limit=2&format=ndjson", store: goldenLogs()},
		{name: "get-activation-logs-sse", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1/logs?limit=2", accept: "text/event-stream", store: goldenLogs()},
		{name: "get-activation-logs-ndjson-last", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1/logs?cursor=2", accept: "application/x-ndjson", store: goldenLogs()},
		{name: "get-activation-logs-sse-lines", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_2/logs?format=sse", store: goldenMultilineLog()},
		{name: "get-activation-tree", method: http.MethodGet, path: "/v1/tenants/t_abc123/activations/act_1/tree", store: goldenTree()},
		{name: "list-subscriptions", method: http.MethodGet, path: goldenNS + "/subscriptions", store: &testutil.FakePersistence{
			ListSubscriptionBindingsFn: func(context.Context, string, string) ([]domain.Subscription, error) {
				return goldenSubscriptions(), nil
			},
		}},
		{name: "list-subscriptions-empty", method: http.MethodGet, path: goldenNS + "/subscriptions", store: &testutil.FakePersistence{}},
		{name: "get-subscription", method: http.MethodGet, path: goldenNS + "/subscriptions/orders", store: &testutil.FakePersistence{
			GetSubscriptionBindingFn: func(context.Context, string, string, string) (domain.Subscription, error) {
				return goldenSubscriptions()[0], nil
			},
		}},
		{name: "get-egress-policy-unconfigured", method: http.MethodGet, path: "/v1/tenants/t_abc123/egress-policy", store: &testutil.FakePersistence{}},
		{name: "get-egress-policy", method: http.MethodGet, path: "/v1/tenants/t_abc123/egress-policy", store: &testutil.FakePersistence{
			GetEgressPolicyFn: func(context.Context, string) (domain.EgressPolicy, error) {
				return domain.EgressPolicy{AllowedHosts: []string{"api.example.com"}, AllowedCIDRs: []string{"203.0.113.0/24"}, DeniedHosts: []string{"bad.example.com"}, DefaultDeny: true, UpdatedAtMS: 1700000000900}, nil
			},
		}},
		{name: "get-active-signing-key", method: http.MethodGet, path: "/v1/tenants/t_abc123/signing-keys/active", store: &testutil.FakePersistence{
			GetSigningKeyFn: func(context.Context, string) (domain.SigningKey, error) {
				return domain.SigningKey{KID: "kid_abc", Algorithm: "ed25519", PublicKey: []byte{1, 2, 3, 4}, CreatedAtMS: 1700000000700}, nil
			},
		}},
		{name: "get-audit", method: http.MethodGet, path: "/v1/tenants/t_abc123/audit", recorder: true, store: goldenAudit(t)},
		{name: "delete-schedule", method: http.MethodDelete, path: goldenNS + "/schedules/nightly", store: &testutil.FakePersistence{
			GetScheduleFn: func(context.Context, string, string, string) (domain.Schedule, error) {
				return domain.Schedule{Tenant: "t_abc123", Namespace: "ns1", Name: "nightly"}, nil
			},
		}},
		{
			name: "invoke-sync", method: http.MethodPost, path: goldenNS + "/functions/fn1:invoke", body: `{"ref":{"alias":"prod"},"mode":"sync","event":{"n":1}}`,
			store: goldenInvokable(), invoker: goldenInvoker(domain.InvocationResult{
				ActivationID: "act_sync", RequestID: "req_inv", Status: "success", DurationMS: 12,
				Result: &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"content-type": "text/plain"}, Body: "hi"},
			}),
		},
		{
			name: "invoke-sync-failed", method: http.MethodPost, path: goldenNS + "/functions/fn1:invoke", body: `{"ref":{"version":1}}`,
			store: goldenInvokable(), invoker: goldenInvoker(domain.InvocationResult{
				ActivationID: "act_fail", Status: "error", DurationMS: 3,
				Error: &domain.InvocationError{Type: "TypeError", Message: "boom", Stack: "at f"},
			}),
		},
		{
			name: "invoke-sync-timeout", method: http.MethodPost, path: goldenNS + "/functions/fn1:invoke", body: `{"ref":{"version":1}}`,
			store: goldenInvokable(), invoker: goldenInvoker(domain.InvocationResult{
				ActivationID: "act_slow", Status: domain.StatusTimeout, DurationMS: 2000,
				Error: &domain.InvocationError{Type: "Timeout", Message: "runtime timeout"},
			}),
		},
		{name: "delete-function", method: http.MethodDelete, path: goldenNS + "/functions/fn1", store: &testutil.FakePersistence{}},
		{name: "no-route", method: http.MethodGet, path: "/v1/nowhere", store: &testutil.FakePersistence{}},
		{name: "publish-nondeterministic", method: http.MethodPost, path: goldenNS + "/functions/wf/versions", body: `{"draft_id":"drf_1"}`, store: goldenWorkflowDraft(t)},
		{name: "healthz", method: http.MethodGet, path: "/healthz", store: &testutil.FakePersistence{}},
		{name: "readyz", method: http.MethodGet, path: "/readyz", store: &testutil.FakePersistence{}},
	}
}

func TestTheAnswersKeepTheirWireFormat(t *testing.T) {
	for _, c := range append(goldenCases(t), goldenListCases()...) {
		t.Run(c.name, func(t *testing.T) {
			got := serveGolden(t, c)
			path := filepath.Join("testdata", "golden", c.name+".http")
			if *updateGolden {
				if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, got, 0o600); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(path) //nolint:gosec // G304: a file of testdata named by the test
			if err != nil {
				t.Fatalf("%v (run go test -run TestTheAnswersKeepTheirWireFormat -update-golden to write it)", err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("the answer changed:\n--- got\n%s\n--- want\n%s", got, want)
			}
		})
	}
}

// serveGolden sends the request of c through the router of a control plane
// for an administrator of t_abc123, and writes down the answer.
func serveGolden(t *testing.T, c goldenCase) []byte {
	t.Helper()
	s := newControlServer(c.store, &testutil.FakeMessaging{})
	s.invoker = c.invoker
	if c.recorder {
		s.recorder = audit.NewRecorder(audit.NewStdoutJSONSink(io.Discard), c.store, observability.NewLoggerWithWriter("test", io.Discard), time.Hour, 100)
	}
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	req := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
	req.Header.Set("Authorization", "Bearer t")
	req.Header.Set("X-Request-Id", goldenRequestID)
	if c.accept != "" {
		req.Header.Set("Accept", c.accept)
	}
	rec := httptest.NewRecorder()
	s.router(oneToken{token: "t", principal: admin}).ServeHTTP(rec, req)
	var out bytes.Buffer
	fmt.Fprintf(&out, "%d\n", rec.Code)
	for _, h := range []string{"Content-Type", "X-CS-Truncated"} {
		if v := rec.Header().Get(h); v != "" {
			fmt.Fprintf(&out, "%s: %s\n", h, v)
		}
	}
	out.WriteString("\n")
	out.Write(rec.Body.Bytes())
	return out.Bytes()
}

func goldenFunction() domain.Function {
	return domain.Function{Tenant: "t_abc123", Namespace: "ns1", Name: "fn1", Runtime: "cs-js", Entry: "function.js", Handler: "default", CreatedAtMS: 1700000000000}
}

func goldenAliases() []domain.Alias {
	return []domain.Alias{{Alias: "prod", Version: 3, UpdatedAtMS: 1700000000100}, {Alias: "canary", Version: 4, UpdatedAtMS: 1700000000200}}
}

func goldenVersion() domain.Version {
	return domain.Version{
		Version: 4,
		SHA256:  "5694d08a2e53ffcae0c3103e5ad6f6076abd960eb1f8a56577040bc1028f702b",
		Config: domain.VersionConfig{
			TimeoutMS: 3000, MemoryMB: 128, MaxConcurrency: 5,
			Env:          map[string]string{"MODE": "live"},
			Capabilities: map[string]any{"kv": map[string]any{"prefixes": []any{"ctr:"}, "ops": []any{"get"}}},
			Authz:        domain.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}},
			Secrets:      []string{"DB=vault/db"},
		},
		PublishedAtMS: 1700000000300,
		Signature:     &domain.BundleSignature{KID: "kid_abc", Algorithm: "ed25519", Sig: []byte{9, 8, 7}, SignedAt: 1700000000250},
	}
}

func goldenActivation() domain.Activation {
	return domain.Activation{
		ActivationID: "act_1", Tenant: "t_abc123", Namespace: "ns1", Function: "fn1",
		Ref: domain.Ref{Function: "fn1", Alias: "prod"},
		Trigger: domain.Trigger{
			Type: "http", Source: map[string]any{"path": "/v1/web/t_abc123/ns1/fn1/prod"},
			Sampling: &domain.SamplingPolicy{Mode: "head", HeadPerMinute: 5},
		},
		Status: "error", StartMS: 1700000001000, EndMS: 1700000001040, DurationMS: 40, ResultTruncated: true,
		Error:           &domain.InvocationError{Type: "Error", Message: "boom"},
		Result:          &domain.FunctionResponse{StatusCode: 500, Body: "b29t", IsBase64Encoded: true},
		RequestID:       "req_1",
		ResolvedVersion: 3, ParentActivationID: "act_0", RootActivationID: "act_0", SamplingDecision: "head",
	}
}

func goldenLogs() *testutil.FakePersistence {
	lines := []string{`{"level":"info","msg":"one"}`, `{"level":"info","msg":"two"}`, `{"level":"warn","msg":"three"}`}
	return &testutil.FakePersistence{
		ListLogsFn: func(_ context.Context, _, _ string, offset, limit int64) (persistence.LogPage, error) {
			end := min(offset+limit, int64(len(lines)))
			return persistence.LogPage{Lines: lines[offset:end], Next: end, Truncated: true, End: end == int64(len(lines))}, nil
		},
	}
}

// goldenMultilineLog is the whole log of an activation whose lines hold
// line breaks.
func goldenMultilineLog() *testutil.FakePersistence {
	lines := []string{"[error] Error: boom\n    at handler (function.js:3:9)", "[info] done\r\n"}
	return &testutil.FakePersistence{
		ListLogsFn: func(context.Context, string, string, int64, int64) (persistence.LogPage, error) {
			return persistence.LogPage{Lines: lines, Next: int64(len(lines)), End: true}, nil
		},
	}
}

func goldenTree() *testutil.FakePersistence {
	records := map[string]domain.Activation{
		"act_1": {ActivationID: "act_1", Function: "fn1", ResolvedVersion: 2, Trigger: domain.Trigger{Type: "http"}, Status: "success", StartMS: 1700000002000, DurationMS: 30},
		"act_2": {
			ActivationID: "act_2", Function: "fn2", ResolvedVersion: 1, Trigger: domain.Trigger{Type: "http"}, Status: "success", StartMS: 1700000002010, DurationMS: 5,
			ParentActivationID: "act_1", RootActivationID: "act_1",
		},
	}
	return &testutil.FakePersistence{
		GetActivationFn: func(_ context.Context, _, id string) (domain.Activation, error) {
			rec, ok := records[id]
			if !ok {
				return domain.Activation{}, persistence.NotFound("activation")
			}
			return rec, nil
		},
		GetActivationChildrenFn: func(_ context.Context, _, id string) ([]string, error) {
			if id == "act_1" {
				return []string{"act_2", "act_gone"}, nil
			}
			return nil, nil
		},
	}
}

func goldenSubscriptions() []domain.Subscription {
	deleted := int64(1700000000600)
	return []domain.Subscription{
		{
			Tenant: "t_abc123", Namespace: "ns1", Name: "orders", Topic: "orders.created", Filter: `body.kind != "ignored"`,
			Ref: domain.Ref{Function: "fn1", Version: 2}, Mode: "unordered", MaxConcurrency: 4, CreatedAtMS: 1700000000500, Enabled: true,
		},
		{
			Tenant: "t_abc123", Namespace: "ns1", Name: "refunds", Topic: "refunds", Ref: domain.Ref{Function: "fn2"}, Mode: "ordered",
			CreatedAtMS: 1700000000550, DeletedAtMS: &deleted,
		},
	}
}

func goldenAudit(t *testing.T) *testutil.FakePersistence {
	t.Helper()
	events := []domain.AuditEvent{
		{
			SchemaVersion: "1", EventID: "evt_2", Timestamp: time.UnixMilli(1700000003000).UTC(), Tenant: "t_abc123", Actor: "u1",
			Action: "function.publish", Resource: "fn://t_abc123/ns1/fn1@v4", Outcome: domain.AuditSuccess, RequestID: "req_9",
			Detail: map[string]any{"alias": "prod", "sha256": "abc"},
		},
		{
			SchemaVersion: "1", Timestamp: time.UnixMilli(1700000002000).UTC(), Tenant: "t_abc123", Action: "function.create",
			Resource: "fn://t_abc123/ns1/fn1", Outcome: domain.AuditSuccess,
		},
	}
	// The events as the storage returns them, through their stored JSON.
	var stored []domain.AuditEvent
	for _, e := range events {
		raw, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		var back domain.AuditEvent
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		stored = append(stored, back)
	}
	return &testutil.FakePersistence{
		ListAuditEventsFn: func(context.Context, string, domain.AuditFilter, string, int) ([]domain.AuditEvent, string, error) {
			return stored, "older", nil
		},
	}
}

// goldenInvokable is the storage of a function fn1 whose version 1, which
// prod points to, administrators may invoke.
func goldenInvokable() *testutil.FakePersistence {
	return &testutil.FakePersistence{
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Version: 1, SHA256: "abc", Config: domain.VersionConfig{TimeoutMS: 1000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"role:admin"}}}}, nil
		},
	}
}

func goldenInvoker(result domain.InvocationResult) invoke.Invoker {
	return invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) { return result, nil })
}

// goldenWorkflowDraft is the storage of a draft of a workflow that reads the
// clock, which breaks its replay.
func goldenWorkflowDraft(t *testing.T) *testutil.FakePersistence {
	t.Helper()
	files := map[string][]byte{
		"function.js":   []byte("export default function(input, ctx) {\n  return { statusCode: 200, body: String(Date.now()) };\n}\n"),
		"manifest.json": cadenceManifest(t, domain.CadenceKindWorkflow),
	}
	draft, _ := freezeDraftBundle(t, files)
	return &testutil.FakePersistence{
		GetDraftFn: func(context.Context, string, string, string, string) (domain.Draft, error) { return draft, nil },
	}
}
