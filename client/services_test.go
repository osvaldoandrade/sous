package client

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// wireCase is a call of a service method, the request it must send, and the
// answer it must return.
type wireCase struct {
	name string
	call func(ctx context.Context, c *Client) (any, error)
	// The request.
	method string
	path   string
	query  string
	body   string
	header map[string]string
	// public is a call that sends no token.
	public bool
	// The answer: want, as JSON, or raw when it is set, with status (200
	// when 0); call must return want.
	status int
	raw    string
	want   any
}

func (tc wireCase) run(t *testing.T) {
	t.Helper()
	status := tc.status
	if status == 0 {
		status = http.StatusOK
	}
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		switch {
		case tc.raw != "":
			w.WriteHeader(status)
			_, _ = w.Write([]byte(tc.raw))
		case status == http.StatusNoContent:
			w.WriteHeader(status)
		default:
			writeJSON(w, status, tc.want)
		}
	}, func(o *Options) { o.TokenSource = StaticToken("tok") })
	got, err := tc.call(context.Background(), h.c)
	if err != nil {
		t.Fatalf("error %v", err)
	}
	r := h.only()
	if r.Method != tc.method || r.Path != tc.path {
		t.Errorf("request %s %s, want %s %s", r.Method, r.Path, tc.method, tc.path)
	}
	if q := r.Query.Encode(); q != tc.query {
		t.Errorf("query %q, want %q", q, tc.query)
	}
	switch {
	case tc.body == "" && len(r.Body) > 0:
		t.Errorf("body %s, want none", r.Body)
	case tc.body != "" && r.Header.Get("Content-Type") == contentTypeJSON:
		if !jsonEqual(t, r.Body, tc.body) {
			t.Errorf("body %s, want %s", r.Body, tc.body)
		}
	case tc.body != "" && string(r.Body) != tc.body:
		t.Errorf("body %q, want %q", r.Body, tc.body)
	}
	if auth, want := r.Header.Get("Authorization"), "Bearer tok"; auth != want && !tc.public || auth != "" && tc.public {
		t.Errorf("Authorization %q", auth)
	}
	for k, v := range tc.header {
		if r.Header.Get(k) != v {
			t.Errorf("%s: %q, want %q", k, r.Header.Get(k), v)
		}
	}
	if !reflect.DeepEqual(got, tc.want) {
		gotJSON, _ := json.Marshal(got)
		wantJSON, _ := json.Marshal(tc.want)
		t.Errorf("answer %s, want %s", gotJSON, wantJSON)
	}
}

const (
	nsPath = "/v1/tenants/acme/namespaces/payments"
	key    = "key-12345678"
)

var (
	function = api.Function{Tenant: "acme", Namespace: "payments", Name: "reconcile", Runtime: "cs-js", Entry: "function.js", Handler: "default", CreatedAtMS: 1}
	version  = api.Version{Version: 3, SHA256: "ab", Config: api.VersionConfig{TimeoutMS: 1000, Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}}}, PublishedAtMS: 2}
	alias    = api.Alias{Alias: "prod", Version: 3, UpdatedAtMS: 4}
	schedule = api.Schedule{
		Tenant: "acme", Namespace: "payments", Name: "nightly", EverySeconds: 60, OverlapPolicy: "skip",
		Ref: api.FunctionRef{Function: "reconcile", Alias: "prod"}, Enabled: true,
	}
	binding = api.WorkerBinding{
		Tenant: "acme", Namespace: "payments", Name: "orders", Domain: "d", Tasklist: "tl",
		ActivityMap: map[string]api.FunctionRef{"Charge": {Function: "reconcile", Alias: "prod"}}, Enabled: true,
	}
	subscription = api.Subscription{
		Tenant: "acme", Namespace: "payments", Name: "orders", Topic: "orders.created",
		Ref: api.FunctionRef{Function: "reconcile", Alias: "prod"}, Mode: "ordered", Enabled: true,
	}
	activation = api.Activation{
		ActivationID: "act-1", Tenant: "acme", Namespace: "payments", Function: "reconcile",
		Ref: api.FunctionRef{Function: "reconcile", Version: 3}, Trigger: api.Trigger{Type: "api", Source: map[string]any{}}, Status: "success", StartMS: 5,
	}
)

func page[T any](items ...T) api.List[T] { return api.List[T]{Items: items, NextCursor: "next"} }

func TestTheServicesSendTheirCalls(t *testing.T) {
	since := time.UnixMilli(1700000000000)
	cases := []wireCase{
		{
			name: "Health.Live", public: true, method: "GET", path: "/healthz", want: api.Status{Status: api.StatusOK},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Health.Live(ctx) },
		},
		{
			name: "Health.Ready", public: true, method: "GET", path: "/readyz", want: api.Status{Status: api.StatusReady},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Health.Ready(ctx) },
		},
		{
			name: "Info.Get", public: true, method: "GET", path: "/v1/info",
			want: api.Info{Version: "v1.2.3", APIVersion: "v1", Limits: api.InfoLimits{MaxBundleBytes: 16}, Features: api.InfoFeatures{Runtimes: []string{"cs-js"}}},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Info.Get(ctx) },
		},
		{
			name: "Auth.Provider", public: true, method: "GET", path: "/v1/auth/provider",
			want: api.LoginInfo{Provider: "tikti", Issuer: "https://tikti", TokenURL: "https://tikti/v1/oauth2/token", Audience: "sous"},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Auth.Provider(ctx) },
		},
		{
			name: "Auth.Whoami", method: "GET", path: "/v1/auth/whoami",
			want: api.Whoami{Sub: "svc", Tenant: "acme", Roles: []string{"admin"}, ExpiresAt: 9},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Auth.Whoami(ctx) },
		},
		{
			name: "Namespaces.ListPage", method: "GET", path: "/v1/tenants/acme/namespaces", query: "cursor=c1&limit=10",
			want: page(api.Namespace{Name: "payments"}),
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Namespaces.ListPage(ctx, ListOptions{Limit: 10, Cursor: "c1"})
			},
		},

		{
			name: "Functions.Create", method: "POST", path: nsPath + "/functions", status: http.StatusCreated,
			body:   `{"name":"reconcile","runtime":"cs-js","entry":"function.js","handler":"default"}`,
			header: map[string]string{"Idempotency-Key": key}, want: function,
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Functions.Create(ctx, api.CreateFunctionRequest{Name: "reconcile", Runtime: "cs-js", Entry: "function.js", Handler: "default"}, IdempotencyKey(key))
			},
		},
		{
			name: "Functions.ListPage", method: "GET", path: nsPath + "/functions", query: "limit=2", want: page(function),
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Functions.ListPage(ctx, ListOptions{Limit: 2})
			},
		},
		{
			name: "Functions.Get", method: "GET", path: nsPath + "/functions/reconcile", query: "include_deleted=true",
			want: api.FunctionDetail{Aliases: []api.Alias{alias}, Function: function, LatestVersion: &version},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Functions.Get(ctx, "reconcile", IncludeDeleted())
			},
		},
		{
			name: "Functions.Delete", method: "DELETE", path: nsPath + "/functions/reconcile", status: http.StatusNoContent,
			call: func(ctx context.Context, c *Client) (any, error) { return nil, c.Functions.Delete(ctx, "reconcile") },
		},
		{
			name: "Functions.UploadDraft of files", method: "PUT", path: nsPath + "/functions/reconcile/draft",
			body:   `{"files":{"function.js":"ZXhwb3J0IGRlZmF1bHQgKCkgPT4ge30=","manifest.json":"e30="}}`,
			header: map[string]string{"Content-Type": "application/json"},
			want:   api.DraftUploaded{DraftID: "drf_1", ExpiresAtMS: 6, SHA256: "cd", SizeBytes: 7},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Functions.UploadDraft(ctx, "reconcile", Draft{Files: map[string][]byte{
					"function.js": []byte("export default () => {}"), "manifest.json": []byte("{}"),
				}})
			},
		},
		{
			name: "Functions.UploadDraft of a gzip tar", method: "PUT", path: nsPath + "/functions/reconcile/draft",
			body: "\x1f\x8b-tar-gz", header: map[string]string{"Content-Type": "application/gzip"},
			want: api.DraftUploaded{DraftID: "drf_2"},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Functions.UploadDraft(ctx, "reconcile", Draft{TarGz: []byte("\x1f\x8b-tar-gz")})
			},
		},

		{
			name: "Versions.Publish", method: "POST", path: nsPath + "/functions/reconcile/versions", status: http.StatusCreated,
			body:   `{"draft_id":"drf_1","alias":"prod","config":{"timeout_ms":1000,"memory_mb":0,"max_concurrency":0,"env":null,"capabilities":null,"authz":{"invoke_http_roles":["role:app"],"invoke_schedule_roles":null,"invoke_cadence_roles":null}}}`,
			header: map[string]string{"Idempotency-Key": key, "X-CS-Signature": "kid1:c2ln"},
			want:   api.VersionPublished{PublishedAtMS: 8, SHA256: "ef", Version: 3},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Versions.Publish(ctx, "reconcile", api.PublishVersionRequest{
					DraftID: "drf_1", Alias: "prod",
					Config: api.VersionConfig{TimeoutMS: 1000, Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}}},
				}, IdempotencyKey(key), Signature("kid1:c2ln"))
			},
		},
		{
			name: "Versions.ListPage", method: "GET", path: nsPath + "/functions/reconcile/versions", query: "cursor=3", want: page(version),
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Versions.ListPage(ctx, "reconcile", ListOptions{Cursor: "3"})
			},
		},
		{
			name: "Versions.Get", method: "GET", path: nsPath + "/functions/reconcile/versions/3", want: version,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Versions.Get(ctx, "reconcile", 3) },
		},
		{
			name: "Versions.SBOM", method: "GET", path: nsPath + "/functions/reconcile/versions/3/sbom",
			header: map[string]string{"Accept": "application/vnd.cyclonedx+json, application/json"},
			raw:    `{"bomFormat":"CycloneDX","specVersion":"1.5"}`, want: []byte(`{"bomFormat":"CycloneDX","specVersion":"1.5"}`),
			call: func(ctx context.Context, c *Client) (any, error) { return c.Versions.SBOM(ctx, "reconcile", 3) },
		},

		{
			name: "Aliases.Set", method: "PUT", path: nsPath + "/functions/reconcile/aliases/prod", body: `{"version":3}`, want: alias,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Aliases.Set(ctx, "reconcile", "prod", 3) },
		},
		{
			name: "Aliases.Get", method: "GET", path: nsPath + "/functions/reconcile/aliases/prod", want: alias,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Aliases.Get(ctx, "reconcile", "prod") },
		},
		{
			name: "Aliases.ListPage", method: "GET", path: nsPath + "/functions/reconcile/aliases", want: page(alias),
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Aliases.ListPage(ctx, "reconcile", ListOptions{})
			},
		},
		{
			name: "Aliases.Delete", method: "DELETE", path: nsPath + "/functions/reconcile/aliases/prod", status: http.StatusNoContent,
			call: func(ctx context.Context, c *Client) (any, error) {
				return nil, c.Aliases.Delete(ctx, "reconcile", "prod")
			},
		},

		{
			name: "Invocations.Sync", method: "POST", path: nsPath + "/functions/reconcile:invoke",
			body: `{"ref":{"alias":"prod"},"mode":"sync","event":{"order":42}}`,
			want: api.InvokeResult{ActivationID: "act-1", DurationMS: 3, Status: "error", Error: &api.InvocationError{Type: "Error", Message: "boom"}},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Invocations.Sync(ctx, "reconcile", api.InvokeRef{Alias: "prod"}, map[string]int{"order": 42})
			},
		},
		{
			name: "Invocations.Sync without an event", method: "POST", path: nsPath + "/functions/reconcile:invoke",
			body: `{"ref":{"version":3},"mode":"sync","event":{}}`,
			want: api.InvokeResult{ActivationID: "act-1", Status: "success", Result: &api.FunctionResponse{StatusCode: 200, Body: "ok"}},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Invocations.Sync(ctx, "reconcile", api.InvokeRef{Version: 3}, nil)
			},
		},
		{
			name: "Invocations.Async", method: "POST", path: nsPath + "/functions/reconcile:invoke", status: http.StatusAccepted,
			body: `{"ref":{"alias":"prod"},"mode":"async","event":[1,2]}`, header: map[string]string{"Idempotency-Key": key},
			want: api.InvokeQueued{ActivationID: "act-1", Status: api.InvokeStatusQueued},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Invocations.Async(ctx, "reconcile", api.InvokeRef{Alias: "prod"}, []int{1, 2}, IdempotencyKey(key))
			},
		},

		{
			name: "Activations.ListPage", method: "GET", path: "/v1/tenants/acme/activations",
			query: "cursor=c&function=reconcile&limit=50&namespace=payments&since=1700000000000&status=error&until=1700000060000",
			want:  page(activation),
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Activations.ListPage(ctx, ActivationListOptions{
					ListOptions: ListOptions{Limit: 50, Cursor: "c"}, Namespace: "payments", Function: "reconcile",
					Status: "error", Since: since, Until: since.Add(time.Minute),
				})
			},
		},
		{
			name: "Activations.Get", method: "GET", path: "/v1/tenants/acme/activations/act-1", want: activation,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Activations.Get(ctx, "act-1") },
		},
		{
			name: "Activations.Tree", method: "GET", path: "/v1/tenants/acme/activations/act-1/tree",
			want: api.ActivationTree{ActivationID: "act-1", MaxDepth: 10, MaxNodes: 1000, Tree: &api.ActivationTreeNode{
				ActivationID: "act-1",
				Children:     []*api.ActivationTreeNode{{ActivationID: "act-2", ParentActivationID: "act-1"}},
			}},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Activations.Tree(ctx, "act-1") },
		},
		{
			name: "Logs.ListPage", method: "GET", path: "/v1/tenants/acme/activations/act-1/logs", query: "cursor=2&limit=2",
			header: map[string]string{"Accept": "application/json"},
			want:   api.ActivationLogs{Chunks: []string{"[info] a", "[error] b\nc"}, Cursor: "4", NextCursor: "4", Truncated: true},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Logs.ListPage(ctx, "act-1", ListOptions{Limit: 2, Cursor: "2"})
			},
		},

		{
			name: "Schedules.Create", method: "POST", path: nsPath + "/schedules", status: http.StatusCreated,
			body: `{"name":"nightly","every_seconds":60,"overlap_policy":"skip","ref":{"function":"reconcile","alias":"prod"},"payload":{"full":true}}`,
			want: schedule,
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Schedules.Create(ctx, api.CreateScheduleRequest{
					Name: "nightly", EverySeconds: 60, OverlapPolicy: "skip",
					Ref: api.FunctionRef{Function: "reconcile", Alias: "prod"}, Payload: map[string]bool{"full": true},
				})
			},
		},
		{
			name: "Schedules.ListPage", method: "GET", path: nsPath + "/schedules", want: page(schedule),
			call: func(ctx context.Context, c *Client) (any, error) { return c.Schedules.ListPage(ctx, ListOptions{}) },
		},
		{
			name: "Schedules.Get", method: "GET", path: nsPath + "/schedules/nightly", want: schedule,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Schedules.Get(ctx, "nightly") },
		},
		{
			name: "Schedules.Update", method: "PUT", path: nsPath + "/schedules/nightly",
			body:   `{"every_seconds":0,"overlap_policy":"queue","ref":{"function":"reconcile","version":3},"payload":{"full":false},"cron":"0 3 * * *","tz":"UTC","jitter_ms":500}`,
			header: map[string]string{"Idempotency-Key": key},
			want:   schedule,
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Schedules.Update(ctx, "nightly", api.UpdateScheduleRequest{
					OverlapPolicy: "queue", Ref: api.FunctionRef{Function: "reconcile", Version: 3}, Payload: map[string]bool{"full": false},
					Cron: "0 3 * * *", TZ: "UTC", JitterMs: 500,
				}, IdempotencyKey(key))
			},
		},
		{
			name: "Schedules.Delete", method: "DELETE", path: nsPath + "/schedules/nightly", status: http.StatusNoContent,
			call: func(ctx context.Context, c *Client) (any, error) { return nil, c.Schedules.Delete(ctx, "nightly") },
		},

		{
			name: "Workers.Create", method: "POST", path: nsPath + "/cadence/workers", status: http.StatusCreated,
			body: `{"name":"orders","domain":"d","tasklist":"tl","worker_id":"w","activity_map":{"Charge":{"function":"reconcile","alias":"prod"}},"pollers":{"activity":2},"limits":{"max_inflight_tasks":8}}`,
			want: binding,
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Workers.Create(ctx, api.CreateWorkerBindingRequest{
					Name: "orders", Domain: "d", Tasklist: "tl", WorkerID: "w",
					ActivityMap: map[string]api.FunctionRef{"Charge": {Function: "reconcile", Alias: "prod"}},
					Pollers:     api.WorkerPollers{Activity: 2}, Limits: api.WorkerLimits{MaxInflightTasks: 8},
				})
			},
		},
		{
			name: "Workers.ListPage", method: "GET", path: nsPath + "/cadence/workers", want: page(binding),
			call: func(ctx context.Context, c *Client) (any, error) { return c.Workers.ListPage(ctx, ListOptions{}) },
		},
		{
			name: "Workers.Get", method: "GET", path: nsPath + "/cadence/workers/orders", want: binding,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Workers.Get(ctx, "orders") },
		},
		{
			name: "Workers.Update", method: "PUT", path: nsPath + "/cadence/workers/orders",
			body: `{"name":"","domain":"d","tasklist":"tl","worker_id":"","activity_map":null,"pollers":{"activity":0},"limits":{"max_inflight_tasks":0},"enabled":false}`,
			want: binding,
			call: func(ctx context.Context, c *Client) (any, error) {
				disabled := false
				return c.Workers.Update(ctx, "orders", api.CreateWorkerBindingRequest{Domain: "d", Tasklist: "tl", Enabled: &disabled})
			},
		},
		{
			name: "Workers.Delete", method: "DELETE", path: nsPath + "/cadence/workers/orders", status: http.StatusNoContent,
			call: func(ctx context.Context, c *Client) (any, error) { return nil, c.Workers.Delete(ctx, "orders") },
		},

		{
			name: "Subscriptions.Create", method: "POST", path: nsPath + "/subscriptions", status: http.StatusCreated,
			body: `{"name":"orders","topic":"orders.created","ref":{"function":"reconcile","alias":"prod"},"mode":"ordered"}`,
			want: subscription,
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Subscriptions.Create(ctx, api.CreateSubscriptionRequest{
					Name: "orders", Topic: "orders.created",
					Ref: api.FunctionRef{Function: "reconcile", Alias: "prod"}, Mode: "ordered",
				})
			},
		},
		{
			name: "Subscriptions.ListPage", method: "GET", path: nsPath + "/subscriptions", want: page(subscription),
			call: func(ctx context.Context, c *Client) (any, error) { return c.Subscriptions.ListPage(ctx, ListOptions{}) },
		},
		{
			name: "Subscriptions.Get", method: "GET", path: nsPath + "/subscriptions/orders", want: subscription,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Subscriptions.Get(ctx, "orders") },
		},
		{
			name: "Subscriptions.Update", method: "PUT", path: nsPath + "/subscriptions/orders",
			body: `{"topic":"orders.paid","ref":{"function":"reconcile","version":3},"mode":"unordered","max_concurrency":4}`,
			want: subscription,
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Subscriptions.Update(ctx, "orders", api.UpdateSubscriptionRequest{
					Topic: "orders.paid",
					Ref:   api.FunctionRef{Function: "reconcile", Version: 3}, Mode: "unordered", MaxConcurrency: 4,
				})
			},
		},
		{
			name: "Subscriptions.Delete", method: "DELETE", path: nsPath + "/subscriptions/orders", status: http.StatusNoContent,
			call: func(ctx context.Context, c *Client) (any, error) { return nil, c.Subscriptions.Delete(ctx, "orders") },
		},
		{
			name: "Subscriptions.Enable", method: "POST", path: nsPath + "/subscriptions/orders:enable", want: subscription,
			header: map[string]string{"Idempotency-Key": key},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Subscriptions.Enable(ctx, "orders", IdempotencyKey(key))
			},
		},
		{
			name: "Subscriptions.Disable", method: "POST", path: nsPath + "/subscriptions/orders:disable", want: subscription,
			call: func(ctx context.Context, c *Client) (any, error) { return c.Subscriptions.Disable(ctx, "orders") },
		},

		{
			name: "Egress.Get", method: "GET", path: "/v1/tenants/acme/egress-policy",
			want: api.AppliedEgressPolicy{Configured: true, EgressPolicy: api.EgressPolicy{AllowedHosts: []string{"api.example.com"}, DefaultDeny: true}},
			call: func(ctx context.Context, c *Client) (any, error) { return c.Egress.Get(ctx) },
		},
		{
			name: "Egress.Put", method: "PUT", path: "/v1/tenants/acme/egress-policy",
			body: `{"allowed_hosts":["api.example.com"],"allowed_cidrs":["10.0.0.0/8"],"default_deny":true}`,
			want: api.AppliedEgressPolicy{Configured: true, EgressPolicy: api.EgressPolicy{
				AllowedHosts: []string{"api.example.com"},
				AllowedCIDRs: []string{"10.0.0.0/8"}, DefaultDeny: true, UpdatedAtMS: 9,
			}},
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Egress.Put(ctx, api.EgressPolicy{AllowedHosts: []string{"api.example.com"}, AllowedCIDRs: []string{"10.0.0.0/8"}, DefaultDeny: true})
			},
		},

		{
			name: "Audit.ListPage", method: "GET", path: "/v1/tenants/acme/audit",
			query: "action=function.publish&actor=svc&limit=5&since=1700000000000",
			want:  page(api.AuditEvent{SchemaVersion: "1", Timestamp: since.UTC(), Tenant: "acme", Action: "function.publish", Resource: "fn://acme/payments/reconcile@v3", Outcome: "success"}),
			call: func(ctx context.Context, c *Client) (any, error) {
				return c.Audit.ListPage(ctx, AuditListOptions{ListOptions: ListOptions{Limit: 5}, Since: since, Actor: "svc", Action: "function.publish"})
			},
		},

		{
			name: "SigningKeys.Rotate", method: "POST", path: "/v1/tenants/acme/signing-keys/rotate",
			want: api.RotatedSigningKey{KID: "kid2", Algorithm: "ed25519", PublicKey: []byte{1}, PrivateKey: []byte{2}, CreatedAtMS: 1},
			call: func(ctx context.Context, c *Client) (any, error) { return c.SigningKeys.Rotate(ctx) },
		},
		{
			name: "SigningKeys.Active", method: "GET", path: "/v1/tenants/acme/signing-keys/active",
			want: api.SigningKey{KID: "kid2", Algorithm: "ed25519", PublicKey: []byte{1}, CreatedAtMS: 1},
			call: func(ctx context.Context, c *Client) (any, error) { return c.SigningKeys.Active(ctx) },
		},
		{
			name: "SigningKeys.Revoke", method: "POST", path: "/v1/tenants/acme/signing-keys/kid1:revoke",
			want: api.SigningKey{KID: "kid1", Algorithm: "ed25519", PublicKey: []byte{1}, CreatedAtMS: 1, RevokedAtMS: 2},
			call: func(ctx context.Context, c *Client) (any, error) { return c.SigningKeys.Revoke(ctx, "kid1") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}

// A call that answers no body returns nothing; nil here stands for that.
func TestDeletesReturnNothing(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, _ request) { w.WriteHeader(http.StatusNoContent) })
	if err := h.c.Functions.Delete(context.Background(), "reconcile"); err != nil {
		t.Fatal(err)
	}
}

func TestAnUploadNeedsFilesOrATarGzButNotBoth(t *testing.T) {
	h := newHarness(t, ok(api.DraftUploaded{}))
	for _, d := range []Draft{{}, {Files: map[string][]byte{"a": nil}, TarGz: []byte{1}}} {
		if _, err := h.c.Functions.UploadDraft(context.Background(), "reconcile", d); err == nil {
			t.Errorf("draft %+v was sent", d)
		}
	}
	if len(h.requests()) != 0 {
		t.Error("an invalid draft reached the server")
	}
}

func TestTheAnswerOfACallIsDecodedLeniently(t *testing.T) {
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		_, _ = w.Write([]byte(`{"name":"payments","added_in_a_later_release":true}`))
	})
	got, err := h.c.Namespaces.ListPage(context.Background(), ListOptions{})
	if err != nil || len(got.Items) != 0 {
		t.Fatalf("%+v, %v", got, err)
	}
	h = newHarness(t, func(w http.ResponseWriter, _ request) { _, _ = w.Write([]byte("not json")) })
	if _, err := h.c.Info.Get(context.Background()); err == nil {
		t.Fatal("an answer that is not JSON decoded")
	}
}
