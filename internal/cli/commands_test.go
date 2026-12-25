package cli

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
)

// route is an answer of the fake control plane to one request.
type route struct {
	method, path string
	status       int
	body         string
}

// Each command sends the request of its operation, with its arguments in
// the path and its flags in the body, and prints the answer.
func TestEveryCommandSendsItsRequest(t *testing.T) {
	fn := `{"tenant":"acme","namespace":"default","name":"hello","runtime":"cs-js","entry":"function.js","handler":"default","created_at_ms":1}`
	alias := `{"alias":"prod","version":3,"updated_at_ms":1}`
	schedule := `{"tenant":"acme","namespace":"default","name":"tick","every_seconds":30,"overlap_policy":"skip","ref":{"function":"hello","alias":"prod"},"enabled":true}`
	sub := `{"tenant":"acme","namespace":"default","name":"orders","topic":"orders.created","ref":{"function":"hello","alias":"prod"},"mode":"ordered","enabled":true}`
	worker := `{"tenant":"acme","namespace":"default","name":"pay","domain":"d","tasklist":"t","worker_id":"w","activity_map":{"Charge":{"function":"charge","alias":"prod"}},"enabled":true}`
	key := `{"kid":"kid_1","algorithm":"ed25519","public_key":"AAAA","created_at_ms":1}`
	activation := `{"activation_id":"a1","tenant":"acme","namespace":"default","function":"hello","ref":{"function":"hello","alias":"prod"},"trigger":{"type":"api","source":{}},"status":"success","start_ms":1}`
	tests := []struct {
		name     string
		args     []string
		route    route
		wantBody string
		wantOut  string
	}{
		{
			"fn create",
			[]string{"fn", "create", "hello", "--runtime", "python"},
			route{"POST", nsPath + "/functions", 201, fn},
			`"name":"hello","runtime":"cs-python","entry":"function.py","handler":"default"`, "hello",
		},
		{"fn get", []string{"fn", "get", "hello"}, route{
			"GET", nsPath + "/functions/hello", 200,
			`{"function":` + fn + `,"aliases":[` + alias + `],"latest_version":{"version":3,"sha256":"x","config":{},"published_at_ms":1}}`,
		}, "", "prod=3"},
		{"fn get of one whose log is written at the end", []string{"fn", "get", "hello"}, route{
			"GET", nsPath + "/functions/hello", 200,
			`{"function":` + fn + `,"aliases":[],"latest_version":{"version":3,"sha256":"x","config":{},"published_at_ms":1}}`,
		}, "", "logs:           end"},
		{"fn get of one whose log is live", []string{"fn", "get", "hello"}, route{
			"GET", nsPath + "/functions/hello", 200,
			`{"function":` + fn + `,"aliases":[],"latest_version":{"version":3,"sha256":"x","config":{"logs":"live"},"published_at_ms":1}}`,
		}, "", "logs:           live"},
		{"fn list", []string{"fn", "list"}, route{"GET", nsPath + "/functions", 200, `{"items":[` + fn + `],"next_cursor":""}`}, "", "hello"},
		{"fn delete", []string{"fn", "delete", "hello"}, route{"DELETE", nsPath + "/functions/hello", 204, ""}, "", "function hello"},
		{"fn versions", []string{"fn", "versions", "hello"}, route{
			"GET", nsPath + "/functions/hello/versions", 200,
			`{"items":[{"version":3,"sha256":"abc","config":{"timeout_ms":3000},"published_at_ms":1}],"next_cursor":""}`,
		}, "", "abc"},
		{"fn versions of one", []string{"fn", "versions", "hello", "3"}, route{
			"GET", nsPath + "/functions/hello/versions/3", 200,
			`{"version":3,"sha256":"abc","config":{},"published_at_ms":1}`,
		}, "", "abc"},
		{"fn versions of one that names no durability", []string{"fn", "versions", "hello", "3"}, route{
			"GET", nsPath + "/functions/hello/versions/3", 200,
			`{"version":3,"sha256":"abc","config":{},"published_at_ms":1}`,
		}, "", "sync"},
		{"fn versions of one written after the answer", []string{"fn", "versions", "hello", "4"}, route{
			"GET", nsPath + "/functions/hello/versions/4", 200,
			`{"version":4,"sha256":"abd","config":{"durability":"async"},"published_at_ms":1}`,
		}, "", "async"},
		{"fn versions of one that keeps every activation", []string{"fn", "versions", "hello", "3"}, route{
			"GET", nsPath + "/functions/hello/versions/3", 200,
			`{"version":3,"sha256":"abc","config":{},"published_at_ms":1}`,
		}, "", "always"},
		{"fn versions of one sampled at its tail", []string{"fn", "versions", "hello", "5"}, route{
			"GET", nsPath + "/functions/hello/versions/5", 200,
			`{"version":5,"sha256":"abe","config":{"sampling":{"mode":"tail","tail_on_error":true,"tail_on_slow_ms":250}},"published_at_ms":1}`,
		}, "", "tail errors,slow>=250ms"},
		{"fn versions sampled at their head", []string{"fn", "versions", "hello"}, route{
			"GET", nsPath + "/functions/hello/versions", 200,
			`{"items":[{"version":6,"sha256":"abf","config":{"sampling":{"mode":"head","head_per_minute":10}},"published_at_ms":1}],"next_cursor":""}`,
		}, "", "head 10/min"},
		{"fn get of one sampled by probability", []string{"fn", "get", "hello"}, route{
			"GET", nsPath + "/functions/hello", 200,
			`{"function":` + fn + `,"aliases":[],"latest_version":{"version":7,"sha256":"x","config":{"sampling":{"mode":"probabilistic","probability":0.05}},"published_at_ms":1}}`,
		}, "", "probabilistic 0.05"},
		{"fn versions of one whose log is live", []string{"fn", "versions", "hello", "5"}, route{
			"GET", nsPath + "/functions/hello/versions/5", 200,
			`{"version":5,"sha256":"abe","config":{"logs":"live"},"published_at_ms":1}`,
		}, "", "logs:       live"},
		{"fn sbom", []string{"fn", "sbom", "hello", "3"}, route{"GET", nsPath + "/functions/hello/versions/3/sbom", 200, `{"bomFormat":"CycloneDX"}`}, "", `{"bomFormat":"CycloneDX"}`},
		{"a name is one segment", []string{"fn", "get", "a/b?c"}, route{"GET", nsPath + "/functions/a%2Fb%3Fc", 200, `{"function":` + fn + `}`}, "", "hello"},
		{"another namespace", []string{"fn", "list", "-n", "payments"}, route{"GET", tenantPath + "/namespaces/payments/functions", 200, `{"items":[],"next_cursor":""}`}, "", ""},
		{"alias set", []string{"alias", "set", "hello", "prod", "3"}, route{"PUT", nsPath + "/functions/hello/aliases/prod", 200, alias}, `{"version":3}`, "prod"},
		{"alias get", []string{"alias", "get", "hello", "prod"}, route{"GET", nsPath + "/functions/hello/aliases/prod", 200, alias}, "", "3"},
		{"alias list", []string{"alias", "list", "hello"}, route{"GET", nsPath + "/functions/hello/aliases", 200, `{"items":[` + alias + `],"next_cursor":""}`}, "", "prod"},
		{"alias delete", []string{"alias", "delete", "hello", "prod"}, route{"DELETE", nsPath + "/functions/hello/aliases/prod", 204, ""}, "", "alias hello@prod"},
		{"activation get", []string{"activation", "get", "a1"}, route{"GET", tenantPath + "/activations/a1", 200, activation}, "", "hello@prod"},
		{
			"activation tree",
			[]string{"activation", "tree", "a1"},
			route{
				"GET", tenantPath + "/activations/a1/tree", 200,
				`{"activation_id":"a1","max_depth":10,"max_nodes":1000,"tree":{"activation_id":"a1","function":"hello","version":3,"status":"success","children":[{"activation_id":"a2","function":"child","status":"error"}]}}`,
			},
			"", "a1 hello@3 success\n  a2 child error\n",
		},
		{
			"schedule create",
			[]string{"schedule", "create", "tick", "--function", "hello@prod", "--every", "1m", "--data", `{"k":1}`},
			route{"POST", nsPath + "/schedules", 201, schedule},
			`"name":"tick","every_seconds":60,"overlap_policy":"skip","ref":{"function":"hello","alias":"prod"},"payload":{"k":1}`, "every 30s",
		},
		{
			"schedule on a cron rule",
			[]string{"schedule", "create", "tick", "--function", "hello@2", "--cron", "0 3 * * *", "--tz", "UTC"},
			route{"POST", nsPath + "/schedules", 201, schedule},
			`"ref":{"function":"hello","version":2},"payload":null,"cron":"0 3 * * *","tz":"UTC"`, "",
		},
		{"schedule list", []string{"schedule", "list"}, route{"GET", nsPath + "/schedules", 200, `{"items":[` + schedule + `],"next_cursor":""}`}, "", "tick"},
		{"schedule get", []string{"schedule", "get", "tick"}, route{"GET", nsPath + "/schedules/tick", 200, schedule}, "", "tick"},
		{
			"schedule update",
			[]string{"schedule", "update", "tick", "--function", "hello@3", "--cron", "0 4 * * *", "--tz", "UTC", "--overlap", "queue", "--jitter", "2s", "--data", `{"k":2}`},
			route{"PUT", nsPath + "/schedules/tick", 200, schedule},
			`{"every_seconds":0,"overlap_policy":"queue","ref":{"function":"hello","version":3},"payload":{"k":2},"cron":"0 4 * * *","tz":"UTC","jitter_ms":2000}`, "every 30s",
		},
		{
			"schedule update replaces what its flags leave out",
			[]string{"schedule", "update", "tick", "--function", "hello@prod", "--every", "45s"},
			route{"PUT", nsPath + "/schedules/tick", 200, schedule},
			`{"every_seconds":45,"overlap_policy":"skip","ref":{"function":"hello","alias":"prod"},"payload":null}`, "tick",
		},
		{"schedule delete", []string{"schedule", "delete", "tick"}, route{"DELETE", nsPath + "/schedules/tick", 204, ""}, "", "schedule tick"},
		{
			"subscription create",
			[]string{"subscription", "create", "orders", "--topic", "orders.created", "--function", "hello@prod", "--mode", "unordered", "--max-concurrency", "4"},
			route{"POST", nsPath + "/subscriptions", 201, sub},
			`"name":"orders","topic":"orders.created","ref":{"function":"hello","alias":"prod"},"mode":"unordered","max_concurrency":4`, "orders",
		},
		{
			"subscription update",
			[]string{"subscription", "update", "orders", "--topic", "t2", "--function", "hello@4"},
			route{"PUT", nsPath + "/subscriptions/orders", 200, sub},
			`"topic":"t2","ref":{"function":"hello","version":4},"mode":"ordered"`, "orders",
		},
		{"subscription enable", []string{"subscription", "enable", "orders"}, route{"POST", nsPath + "/subscriptions/orders:enable", 200, sub}, "", "true"},
		{"subscription disable", []string{"codeq", "subscription", "disable", "orders"}, route{"POST", nsPath + "/subscriptions/orders:disable", 200, sub}, "", "orders"},
		{"subscription list", []string{"subscription", "list"}, route{"GET", nsPath + "/subscriptions", 200, `{"items":[` + sub + `],"next_cursor":""}`}, "", "orders.created"},
		{"subscription get", []string{"subscription", "get", "orders"}, route{"GET", nsPath + "/subscriptions/orders", 200, sub}, "", "orders"},
		{"subscription delete", []string{"subscription", "delete", "orders"}, route{"DELETE", nsPath + "/subscriptions/orders", 204, ""}, "", "subscription orders"},
		{
			"worker create",
			[]string{"worker", "create", "pay", "--domain", "d", "--tasklist", "t", "--worker-id", "w", "--activity", "Charge=charge@prod", "--pollers", "2", "--disabled"},
			route{"POST", nsPath + "/cadence/workers", 201, worker},
			`"name":"pay","domain":"d","tasklist":"t","worker_id":"w","activity_map":{"Charge":{"function":"charge","alias":"prod"}},"pollers":{"activity":2},"limits":{"max_inflight_tasks":0},"kind":"activity","enabled":false`, "Charge=charge@prod",
		},
		{
			"worker update",
			[]string{"cadence", "worker", "update", "pay", "--domain", "d", "--tasklist", "t", "--worker-id", "w", "--activity", "Charge=charge@3", "--kind", "workflow"},
			route{"PUT", nsPath + "/cadence/workers/pay", 200, worker},
			`"activity_map":{"Charge":{"function":"charge","version":3}}`, "pay",
		},
		{"worker list", []string{"worker", "list"}, route{"GET", nsPath + "/cadence/workers", 200, `{"items":[` + worker + `],"next_cursor":""}`}, "", "pay"},
		{"worker get", []string{"worker", "get", "pay"}, route{"GET", nsPath + "/cadence/workers/pay", 200, worker}, "", "pay"},
		{"worker delete", []string{"worker", "delete", "pay"}, route{"DELETE", nsPath + "/cadence/workers/pay", 204, ""}, "", "worker binding pay"},
		{"egress get", []string{"egress", "get"}, route{"GET", tenantPath + "/egress-policy", 200, `{"configured":false,"default_deny":false}`}, "", "false"},
		{
			"egress set",
			[]string{"egress", "set", "--allow-host", "api.example.com", "--allow-cidr", "10.0.0.0/8", "--default-deny"},
			route{"PUT", tenantPath + "/egress-policy", 200, `{"allowed_hosts":["api.example.com"],"default_deny":true,"configured":true}`},
			`{"allowed_hosts":["api.example.com"],"allowed_cidrs":["10.0.0.0/8"],"default_deny":true}`, "api.example.com",
		},
		{
			"audit list",
			[]string{"audit", "list", "--action", "function.publish", "--limit", "1"},
			route{
				"GET", tenantPath + "/audit", 200,
				`{"items":[{"schema_version":"1","ts":"2026-12-21T10:00:00Z","tenant":"acme","actor":"u","action":"function.publish","resource":"fn://acme/default/hello@v3","outcome":"success"},{"schema_version":"1","ts":"2026-12-21T09:00:00Z","tenant":"acme","action":"x","resource":"y","outcome":"success"}],"next_cursor":""}`,
			},
			"", "fn://acme/default/hello@v3",
		},
		{"signing-key active", []string{"signing-key", "active"}, route{"GET", tenantPath + "/signing-keys/active", 200, key}, "", "kid_1"},
		{"signing-key revoke", []string{"signing-key", "revoke", "kid_1"}, route{"POST", tenantPath + "/signing-keys/kid_1:revoke", 200, key}, "", "kid_1"},
		{"namespace list", []string{"namespace", "list"}, route{"GET", tenantPath + "/namespaces", 200, `{"items":[{"name":"default"},{"name":"payments"}],"next_cursor":""}`}, "", "payments"},
		{"info", []string{"info"}, route{"GET", "/v1/info", 200, `{"version":"v1.2.3","api_version":"v1","limits":{},"features":{"runtimes":["cs-js"]}}`}, "", "v1.2.3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			token := h.login(fake)
			fake.on(tt.route.method, tt.route.path, tt.route.status, tt.route.body)
			r := h.run(tt.args...)
			if r.code != 0 {
				t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
			}
			req := fake.only(tt.route.method, tt.route.path)
			if tt.route.path != "/v1/info" && req.bearer() != token {
				t.Errorf("the request carried the token %q", req.bearer())
			}
			if tt.wantBody != "" && !strings.Contains(req.Body, tt.wantBody) {
				t.Errorf("body %s\nwant it to hold %s", req.Body, tt.wantBody)
			}
			if !strings.Contains(r.stdout, tt.wantOut) {
				t.Errorf("printed\n%s\nwant it to hold %q", r.stdout, tt.wantOut)
			}
			// The same command prints the answer as JSON, which reads back.
			if out := h.ok(append(tt.args, "-o", "json")...); tt.route.body != "" && !json.Valid([]byte(out)) {
				t.Errorf("-o json printed %q", out)
			}
		})
	}
}

// What the API answers with an error ends the command with the exit status
// of its kind, and says so on standard error.
func TestErrorAnswers(t *testing.T) {
	tests := []struct {
		status   int
		body     string
		wantCode int
		want     []string
	}{
		{
			404, `{"error":{"code":"CS_NOT_FOUND","message":"function hello not found","request_id":"req_1"}}`, failure.ExitUsage,
			[]string{"error: function hello not found", "code: CS_NOT_FOUND (404), request req_1", "next step: check the name and the namespace"},
		},
		{403, `{"error":{"code":"CS_AUTHZ_DENIED","message":"denied"}}`, failure.ExitUsage, []string{"cs auth whoami"}},
		{
			400, `{"error":{"code":"CS_VALIDATION_FAILED","message":"invalid","details":[{"field":"name","message":"too long"}]}}`, failure.ExitUsage,
			[]string{"field name: too long"},
		},
		{
			422, `{"error":{"code":"CS_WORKFLOW_NON_DETERMINISTIC","message":"not replayable","violations":[{"file":"function.js","line":3,"column":7,"pattern":"Date.now","message":"reads the clock"}]}}`,
			failure.ExitUsage,
			[]string{"field function.js:3:7: Date.now: reads the clock"},
		},
		{
			429, `{"error":{"code":"CS_RATE_LIMITED","message":"too many requests"}}`, failure.ExitRetry,
			[]string{"code: CS_RATE_LIMITED (429)", "next step: repeat the command later"},
		},
		{500, `{"error":{"code":"CS_INTERNAL","message":"failed","request_id":"req_5"}}`, failure.ExitRetry, []string{"the log of the server has request req_5"}},
		{502, `<html>bad gateway</html>`, failure.ExitRetry, []string{"<html>bad gateway</html>"}},
		{504, `{"error":{"code":"CS_RUNTIME_TIMEOUT","message":"the function did not end by its deadline; activation a1"}}`, failure.ExitFunction, []string{"CS_RUNTIME_TIMEOUT (504)"}},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			h.login(fake)
			fake.on("GET", nsPath+"/functions/hello", tt.status, tt.body)
			r := h.run("fn", "get", "hello")
			if r.code != tt.wantCode {
				t.Fatalf("exit %d, want %d: %s", r.code, tt.wantCode, r.stderr)
			}
			for _, want := range tt.want {
				if !strings.Contains(r.stderr, want) {
					t.Errorf("stderr %q lacks %q", r.stderr, want)
				}
			}
			r = h.run("fn", "get", "hello", "-o", "json")
			var report failure.Report
			if err := json.Unmarshal([]byte(r.stderr), &report); err != nil || report.Error.Status != tt.status || report.Error.ExitCode != tt.wantCode {
				t.Fatalf("-o json: %q (%v)", r.stderr, err)
			}
		})
	}
}

// A control plane out of reach ends the command with exit 2.
func TestAControlPlaneOutOfReach(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	fake.srv.Close()
	r := h.run("fn", "list")
	if r.code != failure.ExitRetry || !strings.Contains(r.stderr, "error: could not reach "+fake.srv.URL) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

func TestACommandThatNeedsALogin(t *testing.T) {
	for _, args := range [][]string{{"fn", "list"}, {"invoke", "hello@prod"}, {"auth", "whoami"}, {"auth", "token"}, {"logs", "a1"}} {
		r := newHarness(t).run(args...)
		if r.code != failure.ExitUsage || !strings.Contains(r.stderr, "error: not logged in\nnext step: log in with cs auth login") {
			t.Errorf("cs %s: exit %d: %q", strings.Join(args, " "), r.code, r.stderr)
		}
	}
}

func TestInvoke(t *testing.T) {
	path := nsPath + "/functions/hello:invoke"
	tests := []struct {
		name     string
		args     []string
		answer   string
		wantBody string
		wantCode int
		wantOut  string
	}{
		{
			"by alias",
			[]string{"invoke", "hello@prod", "--data", `{"name":"ada"}`},
			`{"activation_id":"a1","duration_ms":5,"status":"success","result":{"statusCode":200,"headers":{"x":"y"},"body":"hi ada"}}`,
			`{"ref":{"alias":"prod"},"mode":"sync","event":{"name":"ada"}}`, 0, "activation a1: success in 5ms\n200\nx: y\n\nhi ada\n",
		},
		{
			"by version",
			[]string{"invoke", "hello@3"},
			`{"activation_id":"a1","status":"success","result":{"statusCode":204}}`,
			`{"ref":{"version":3},"mode":"sync","event":{}}`, 0, "204",
		},
		{
			"a function that fails",
			[]string{"invoke", "hello@prod"},
			`{"activation_id":"a1","status":"error","error":{"type":"Exception","message":"boom"}}`,
			"", failure.ExitFunction, "error: Exception: boom",
		},
		{"a function out of time", []string{"invoke", "hello@prod"}, `{"activation_id":"a1","status":"timeout"}`, "", failure.ExitFunction, "timeout"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			h.login(fake)
			fake.on("POST", path, 200, tt.answer)
			r := h.run(tt.args...)
			if r.code != tt.wantCode || !strings.Contains(r.stdout, tt.wantOut) {
				t.Fatalf("exit %d:\n%s%s", r.code, r.stdout, r.stderr)
			}
			if tt.wantBody != "" && fake.only("POST", path).Body != tt.wantBody {
				t.Fatalf("sent %s", fake.only("POST", path).Body)
			}
			if tt.wantCode == failure.ExitFunction && !strings.Contains(r.stderr, "next step: read the log of the activation with cs logs a1") {
				t.Fatalf("stderr %q", r.stderr)
			}
		})
	}
}

func TestInvokeAsyncAndWait(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	fake.on("POST", nsPath+"/functions/hello:invoke", 202, `{"activation_id":"a9","status":"queued"}`)
	var queued api.InvokeQueued
	if err := json.Unmarshal([]byte(h.ok("invoke", "hello@prod", "--async", "-o", "json")), &queued); err != nil || queued.ActivationID != "a9" {
		t.Fatalf("got %+v %v", queued, err)
	}
	req := fake.requests("POST", nsPath+"/functions/hello:invoke")[0]
	if !strings.Contains(req.Body, `"mode":"async"`) || req.Header.Get("Idempotency-Key") == "" {
		t.Fatalf("sent %s without a key: %v", req.Body, req.Header)
	}
	fake.on("GET", tenantPath+"/activations/a9", 200, `{"activation_id":"a9","status":"error","error":{"type":"Exception","message":"late"}}`)
	r := h.run("invoke", "hello@prod", "--async", "--wait", "--idempotency-key", "key-12345678")
	if r.code != failure.ExitFunction || !strings.Contains(r.stdout, "a9") {
		t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
	}
	if got := fake.requests("POST", nsPath+"/functions/hello:invoke")[1].Header.Get("Idempotency-Key"); got != "key-12345678" {
		t.Fatalf("Idempotency-Key %q", got)
	}
	if q := fake.only("GET", tenantPath+"/activations/a9").Query; !strings.Contains(q, "wait=") {
		t.Fatalf("the wait was not held: %q", q)
	}
	if r := h.run("invoke", "hello@prod", "--wait"); r.code != failure.ExitUsage || !strings.Contains(r.stderr, "--wait waits for an invocation queued with --async") {
		t.Fatalf("--wait alone: %d %q", r.code, r.stderr)
	}
}
