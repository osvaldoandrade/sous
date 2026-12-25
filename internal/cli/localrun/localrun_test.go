package localrun

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/cli/templates"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// assemble wires the runtimes besides cs-js, as cmd/cs-cli does.
func assemble(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), python.New(w), wasm.New(w))...)
}

func function(t *testing.T, manifest string, files map[string][]byte) fundir.Function {
	t.Helper()
	dir := t.TempDir()
	files["manifest.json"] = []byte(manifest)
	for name, data := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	f, err := fundir.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

const jsManifest = `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
"limits":{"timeoutMs":%d,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get","set","del"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1000},
"invoke":{"functions":["notify"]},"cadence":{"domains":["orders"]}}}`

func js(t *testing.T, code string) fundir.Function {
	t.Helper()
	return function(t, strings.Replace(jsManifest, "%d", "2000", 1), map[string][]byte{"function.js": []byte(code)})
}

func run(t *testing.T, f fundir.Function, in Input) Result {
	t.Helper()
	res, err := Offline(assemble, time.Now).Run(context.Background(), f, in)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// Every template of every runtime runs as it is written, but the module of
// cs-wasm, which is built from its source. Offline, a template that uses
// the services of the platform fails, and says why.
func TestEveryTemplateRuns(t *testing.T) {
	_, noPython := exec.LookPath("python3")
	for _, rt := range templates.Runtimes() {
		for _, name := range templates.Names(rt) {
			t.Run(rt+"/"+name, func(t *testing.T) {
				if rt == domain.RuntimeCSPython && noPython != nil {
					t.Skip("python3 is not installed")
				}
				files, err := templates.Render(rt, name, templates.Variables{Name: "fn"})
				if err != nil {
					t.Fatal(err)
				}
				if rt == domain.RuntimeCSWASM {
					files["module.wasm"] = wasmmod.Module{Handle: wasmmod.ReturnEmpty}.Build()
				}
				manifest := string(files["manifest.json"])
				delete(files, "manifest.json")
				res := run(t, function(t, manifest, files), Input{Event: map[string]any{"k": "v"}})
				code := string(files["function.js"])
				if strings.Contains(code, "cs.kv.") || strings.Contains(code, "cs.codeq.") {
					if res.Invocation.Status != "error" || !strings.Contains(res.Invocation.Error.Message, ErrOffline.Error()) {
						t.Fatalf("got %+v, logs %q", res.Invocation, res.Logs)
					}
					return
				}
				if res.Invocation.Status != "success" || res.Invocation.Result == nil {
					t.Fatalf("got %+v, logs %q", res.Invocation, res.Logs)
				}
			})
		}
	}
}

// The templates of cs-js read the bodies they are given with the helpers of
// the runtime, and fail with a code of their own with CsError.
func TestTheJSTemplatesUseTheHelpersAndCsError(t *testing.T) {
	cases := []struct {
		name, template, trigger string
		event                   map[string]any
		status, body, code      string
	}{
		{"a request with JSON", "http-handler", TriggerHTTP, map[string]any{"isBase64Encoded": true, "body": "eyJpZCI6ICLDqTQyIn0="}, "success", `{"ok":true,"input":{"id":"é42"}}`, ""},
		{"a request without JSON", "http-handler", TriggerHTTP, map[string]any{"isBase64Encoded": true, "body": "bm90IGpzb24="}, "success", `{"error":"the body is not JSON"}`, ""},
		{"a call of the API", "http-handler", TriggerAPI, map[string]any{"id": 7}, "success", `{"ok":true,"input":{"id":7}}`, ""},
		{"a tick", "http-handler", TriggerSchedule, map[string]any{}, "error", "", "WRONG_TRIGGER"},
		{"an activity input", "cadence-activity", TriggerAPI, map[string]any{"input": map[string]any{"raw_base64": "eyJvcmRlcklkIjoiby00MiJ9"}}, "success", `{"ok":true,"result":{"orderId":"o-42"}}`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files, err := templates.Render(domain.RuntimeCSJS, tc.template, templates.Variables{Name: "fn"})
			if err != nil {
				t.Fatal(err)
			}
			manifest := string(files["manifest.json"])
			delete(files, "manifest.json")
			res := run(t, function(t, manifest, files), Input{Event: tc.event, Trigger: tc.trigger})
			inv := res.Invocation
			if inv.Status != tc.status {
				t.Fatalf("got %+v %+v, logs %q", inv, inv.Error, res.Logs)
			}
			if tc.code != "" {
				if inv.Error == nil || inv.Error.Code != tc.code || inv.Error.Retryable == nil || *inv.Error.Retryable {
					t.Fatalf("the error is %+v", inv.Error)
				}
				return
			}
			if inv.Result == nil || inv.Result.Body != tc.body {
				t.Fatalf("got %+v, want the body %s", inv.Result, tc.body)
			}
		})
	}
}

// Offline, every service of the platform fails with an error that says why,
// after the checks of the manifest.
func TestOfflineServicesFailClearly(t *testing.T) {
	tests := []struct {
		call, want string
	}{
		{`await cs.kv.get("k:1")`, "cs.kv.get is not available"},
		{`await cs.kv.set("k:1", 1)`, "cs.kv.set is not available"},
		{`await cs.kv.del("k:1")`, "cs.kv.del is not available"},
		{`await cs.codeq.publish("jobs.x", {})`, "cs.codeq.publish is not available"},
		{`await cs.http.fetch("https://api.example.com/x")`, "cs.http.fetch is not available"},
		{`await cs.invoke("notify@prod", {})`, "cs.invoke is not available"},
		{`cs.cadence.startWorkflow({domain: "orders", workflowId: "w", workflowType: "T", taskList: "l", executionStartToCloseTimeoutSeconds: 60})`, "cs.cadence.startWorkflow is not available"},
		{`cs.cadence.signalWorkflow({domain: "orders", workflowId: "w", signalName: "s"})`, "cs.cadence.signalWorkflow is not available"},
		{`cs.cadence.signalWithStartWorkflow({domain: "orders", workflowId: "w", workflowType: "T", taskList: "l", executionStartToCloseTimeoutSeconds: 60, signalName: "s"})`, "cs.cadence.signalWithStartWorkflow is not available"},
		{`cs.cadence.queryWorkflow({domain: "orders", workflowId: "w", queryType: "q"})`, "cs.cadence.queryWorkflow is not available"},
		{`cs.cadence.cancelWorkflow({domain: "orders", workflowId: "w"})`, "cs.cadence.cancelWorkflow is not available"},
		{`cs.cadence.terminateWorkflow({domain: "orders", workflowId: "w"})`, "cs.cadence.terminateWorkflow is not available"},
		{`cs.cadence.describeWorkflow({domain: "orders", workflowId: "w"})`, "cs.cadence.describeWorkflow is not available"},
		{`cs.cadence.workflowResult({domain: "orders", workflowId: "w"})`, "cs.cadence.workflowResult is not available"},
		{`await cs.kv.get("other")`, "prefix"},
		{`await cs.invoke("other")`, "capabilities.invoke"},
		{`cs.cadence.describeWorkflow({domain: "other", workflowId: "w"})`, "capabilities.cadence.domains"},
	}
	for _, tt := range tests {
		t.Run(tt.call, func(t *testing.T) {
			res := run(t, js(t, "export default async function(event, ctx) { "+tt.call+"; return {statusCode: 200} }"), Input{})
			if res.Invocation.Status != "error" || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, tt.want) {
				t.Fatalf("got %+v", res.Invocation.Error)
			}
			if strings.HasSuffix(tt.want, "is not available") && !strings.Contains(res.Invocation.Error.Message, "cs fn deploy and cs invoke") {
				t.Fatalf("the error does not say what to do: %q", res.Invocation.Error.Message)
			}
		})
	}
	var offlineErr error = &offlineError{call: "cs.kv.get"}
	if !errors.Is(offlineErr, ErrOffline) {
		t.Fatal("the error of an offline call is not ErrOffline")
	}
}

// The function gets the event, the trigger and the variables it is given,
// and its outcome reads as the answer of cs invoke.
func TestRunGivesTheFunctionItsInput(t *testing.T) {
	f := js(t, `export default async function(event, ctx) {
  cs.log.info("ran");
  return {statusCode: 201, headers: {"x": "y"}, body: JSON.stringify({e: event.k, t: ctx.trigger.type, src: ctx.trigger.source, v: cs.env.get("GREETING")})};
}`)
	for _, trigger := range Triggers() {
		t.Run(trigger, func(t *testing.T) {
			res := run(t, f, Input{Event: map[string]any{"k": "v"}, Trigger: trigger, Env: map[string]string{"GREETING": "hi"}})
			inv := res.Invocation
			if inv.Status != "success" || inv.Result == nil {
				t.Fatalf("got %+v: %+v", inv, inv.Error)
			}
			if inv.ActivationID == "" || inv.Result.StatusCode != http.StatusCreated || inv.Result.Headers["x"] != "y" {
				t.Fatalf("got %+v", inv)
			}
			for _, want := range []string{`"e":"v"`, `"t":"` + trigger + `"`, `"v":"hi"`} {
				if !strings.Contains(inv.Result.Body, want) {
					t.Errorf("body %s lacks %s", inv.Result.Body, want)
				}
			}
			if len(res.Logs) != 1 || !strings.Contains(res.Logs[0], "ran") {
				t.Errorf("logs %q", res.Logs)
			}
		})
	}
	if res := run(t, f, Input{Env: map[string]string{"GREETING": "hi"}}); res.Invocation.Result == nil || !strings.Contains(res.Invocation.Result.Body, `"t":"api"`) {
		t.Fatalf("the default trigger: %+v %+v", res.Invocation, res.Invocation.Error)
	}
	_, err := Offline(assemble, time.Now).Run(context.Background(), f, Input{Trigger: "email"})
	if err == nil || !strings.Contains(err.Error(), `unknown trigger "email"`) || failure.ExitCode(err) != failure.ExitUsage {
		t.Fatalf("an unknown trigger: %v", err)
	}
}

func TestRunReportsAFunctionThatFails(t *testing.T) {
	res := run(t, js(t, `export default async function() { throw new Error("boom") }`), Input{})
	if res.Invocation.Status != "error" || res.Invocation.Error.Type != "Exception" || !strings.Contains(res.Invocation.Error.Message, "boom") || res.Invocation.Result != nil {
		t.Fatalf("got %+v", res.Invocation)
	}
	slow := function(t, strings.Replace(jsManifest, "%d", "50", 1), map[string][]byte{
		"function.js": []byte(`export default async function() { while (true) {} }`),
	})
	if res := run(t, slow, Input{}); res.Invocation.Status != "timeout" {
		t.Fatalf("a function past its deadline: %+v", res.Invocation)
	}
}

const pyManifest = `{"schema":"cs.function.script.v1","runtime":"cs-python","entry":"function.py","handler":"default",
"limits":{"timeoutMs":5000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get","set","del"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1000},
"cadence":{"domains":["orders"]}}}`

// A cs-python function runs as cs fn test runs a cs-js one: it gets its
// event, its trigger and its variables, and offline every service of the
// platform fails with an error that says why, after the checks of the
// manifest.
func TestAPythonFunctionRunsOffline(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	f := function(t, pyManifest, map[string][]byte{"function.py": []byte(`import cs
def handler(event, ctx):
    print("ran")
    return {"statusCode": 201, "body": "%s %s %s" % (event["k"], ctx["trigger"]["type"], cs.env.get("GREETING"))}
`)})
	res := run(t, f, Input{Event: map[string]any{"k": "v"}, Trigger: TriggerSchedule, Env: map[string]string{"GREETING": "hi"}})
	if inv := res.Invocation; inv.Status != "success" || inv.Result == nil || inv.Result.StatusCode != http.StatusCreated || inv.Result.Body != "v schedule hi" {
		t.Fatalf("got %+v %+v", inv, inv.Error)
	}
	if len(res.Logs) != 1 || res.Logs[0] != "[info] ran" {
		t.Fatalf("logs %q", res.Logs)
	}
	for _, tt := range []struct{ call, want string }{
		{`cs.kv.get("k:1")`, "cs.kv.get is not available"},
		{`cs.kv.set("k:1", 1)`, "cs.kv.set is not available"},
		{`cs.kv.delete("k:1")`, "cs.kv.del is not available"},
		{`cs.codeq.publish("jobs.x", {})`, "cs.codeq.publish is not available"},
		{`cs.http.fetch("https://api.example.com/x")`, "cs.http.fetch is not available"},
		{`cs.cadence.start_workflow("orders", "w", "T", "l", execution_start_to_close_timeout_seconds=60)`, "cs.cadence.startWorkflow is not available"},
		{`cs.cadence.describe_workflow("orders", "w")`, "cs.cadence.describeWorkflow is not available"},
		{`cs.kv.get("other")`, "prefix"},
		{`cs.cadence.describe_workflow("other", "w")`, "capabilities.cadence.domains"},
	} {
		t.Run(tt.call, func(t *testing.T) {
			f := function(t, pyManifest, map[string][]byte{"function.py": []byte("import cs\ndef handler(event, ctx):\n    " + tt.call + "\n")})
			res := run(t, f, Input{})
			if res.Invocation.Status != "error" || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, tt.want) {
				t.Fatalf("got %+v", res.Invocation.Error)
			}
			if strings.HasSuffix(tt.want, "is not available") && !strings.Contains(res.Invocation.Error.Message, "cs fn deploy and cs invoke") {
				t.Fatalf("the error does not say what to do: %q", res.Invocation.Error.Message)
			}
		})
	}
}

// Offline, the error of a call to a service says how to give the run the
// services: --stack. That of cs.invoke does not, since no flag makes one
// function run another here.
func TestOfflineErrorsSayHowToGetTheServices(t *testing.T) {
	failure := func(call string) string {
		t.Helper()
		res := run(t, js(t, "export default async function(event, ctx) { "+call+"; return {statusCode: 200} }"), Input{})
		if res.Invocation.Status != "error" || res.Invocation.Error == nil {
			t.Fatalf("%s: got %+v", call, res.Invocation)
		}
		return res.Invocation.Error.Message
	}
	for _, call := range []string{`await cs.kv.get("k:1")`, `await cs.codeq.publish("jobs.x", {})`, `await cs.http.fetch("https://api.example.com/x")`, `cs.cadence.describeWorkflow({domain: "orders", workflowId: "w"})`} {
		if msg := failure(call); !strings.Contains(msg, "--stack") {
			t.Errorf("%s: the error does not name --stack: %q", call, msg)
		}
	}
	if msg := failure(`await cs.invoke("notify@prod", {})`); strings.Contains(msg, "--stack") || !strings.Contains(msg, "cs fn deploy and cs invoke") {
		t.Errorf("cs.invoke: the error is %q", msg)
	}
}

// published records what functions published, as whom.
type published struct {
	mu  sync.Mutex
	got []string
}

func (p *published) Publish(_ context.Context, tenant, topic string, payload any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.got = append(p.got, tenant+" "+topic+" "+runtime.JSONString(payload))
	return nil
}

func (p *published) messages() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.got)
}

// On a stack, the calls of the function reach the services of the wiring as
// the tenant the run names, and the function is told that tenant and its
// namespace.
func TestOnAStackTheCallsReachTheServicesAsTheTenant(t *testing.T) {
	ctx := context.Background()
	kv, queue := runtime.NewMemoryKV(), &published{}
	// What deployed functions of two tenants stored under the same key.
	for tenant, value := range map[string]string{"acme": `"of acme"`, "other": `"of other"`} {
		if err := kv.Set(ctx, tenant, "k:seen", value, 0); err != nil {
			t.Fatal(err)
		}
	}
	f := js(t, `export default async function(event, ctx) {
  const seen = cs.kv.get("k:seen");
  cs.kv.set("k:mine", {by: ctx.tenant});
  cs.codeq.publish("jobs.x", {n: 1});
  return {statusCode: 200, body: JSON.stringify({seen, tenant: ctx.tenant, namespace: ctx.namespace, path: ctx.trigger.source.path})};
}`)
	res, err := OnStack(assemble, runtime.Wiring{KV: kv, CodeQ: queue}, time.Now).Run(ctx, f, Input{Tenant: "acme", Namespace: "payments"})
	if err != nil {
		t.Fatal(err)
	}
	inv := res.Invocation
	if inv.Status != "success" || inv.Result == nil {
		t.Fatalf("got %+v: %+v", inv, inv.Error)
	}
	if want := `{"seen":"of acme","tenant":"acme","namespace":"payments","path":"/v1/tenants/acme/namespaces/payments/functions/local:invoke"}`; inv.Result.Body != want {
		t.Fatalf("the function answered %s, want %s", inv.Result.Body, want)
	}
	if got, _ := kv.Get(ctx, "acme", "k:mine"); got != `{"by":"acme"}` {
		t.Errorf("the key of the tenant holds %q", got)
	}
	for _, tenant := range []string{Local, "other"} {
		if got, _ := kv.Get(ctx, tenant, "k:mine"); got != "" {
			t.Errorf("the run wrote %q to the keys of %s", got, tenant)
		}
	}
	if got, want := queue.messages(), []string{`acme jobs.x {"n":1}`}; !slices.Equal(got, want) {
		t.Errorf("the queue received %q, want %q", got, want)
	}

	// The gateway's path of a run that pretends to come from it names them
	// too, and the checks of the manifest hold as offline.
	web, err := OnStack(assemble, runtime.Wiring{KV: kv, CodeQ: queue}, time.Now).Run(ctx, f, Input{Tenant: "acme", Namespace: "payments", Trigger: TriggerHTTP})
	if err != nil || web.Invocation.Result == nil || !strings.Contains(web.Invocation.Result.Body, `"path":"/v1/web/acme/payments/local/local"`) {
		t.Fatalf("as a request of the gateway: %+v %+v (%v)", web.Invocation, web.Invocation.Error, err)
	}
	denied, err := OnStack(assemble, runtime.Wiring{KV: kv, CodeQ: queue}, time.Now).Run(ctx,
		js(t, `export default async function() { cs.kv.get("other:key"); return {statusCode: 200} }`), Input{Tenant: "acme"})
	if err != nil || denied.Invocation.Status != "error" || !strings.Contains(denied.Invocation.Error.Message, "kv prefix not allowed") {
		t.Fatalf("a key outside the prefixes of the manifest: %+v %+v (%v)", denied.Invocation, denied.Invocation.Error, err)
	}
}

// A run that names no tenant runs as the tenant local, in the namespace
// local, as an offline run always did.
func TestARunWithoutATenantIsLocal(t *testing.T) {
	kv := runtime.NewMemoryKV()
	f := js(t, `export default async function(event, ctx) {
  cs.kv.set("k:mine", 1);
  return {statusCode: 200, body: ctx.tenant + " " + ctx.namespace + " " + ctx.function + " " + ctx.trigger.source.path};
}`)
	res, err := OnStack(assemble, runtime.Wiring{KV: kv}, time.Now).Run(context.Background(), f, Input{})
	if err != nil || res.Invocation.Result == nil {
		t.Fatalf("got %+v %+v (%v)", res.Invocation, res.Invocation.Error, err)
	}
	if want := "local local local /v1/tenants/local/namespaces/local/functions/local:invoke"; res.Invocation.Result.Body != want {
		t.Fatalf("the function answered %q, want %q", res.Invocation.Result.Body, want)
	}
	if got, _ := kv.Get(context.Background(), Local, "k:mine"); got != "1" {
		t.Fatalf("the key of the tenant local holds %q", got)
	}
}

// One function runs, on a stack as offline: a call of cs.invoke fails
// whatever the wiring holds, with an error that says what to do instead.
func TestCsInvokeIsNotAvailableOnAStack(t *testing.T) {
	called := false
	w := runtime.Wiring{Invoker: invokerFunc(func() { called = true })}
	f := js(t, `export default async function() { await cs.invoke("notify@prod", {}); return {statusCode: 200} }`)
	res, err := OnStack(assemble, w, time.Now).Run(context.Background(), f, Input{Tenant: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	inv := res.Invocation
	if inv.Status != "error" || inv.Error == nil {
		t.Fatalf("got %+v", inv)
	}
	for _, want := range []string{"cs.invoke is not available", "cs fn deploy and cs invoke"} {
		if !strings.Contains(inv.Error.Message, want) {
			t.Errorf("the error lacks %q: %q", want, inv.Error.Message)
		}
	}
	if called {
		t.Error("the invoker of the wiring was called")
	}
	// The manifest is checked first, as on the platform.
	res, err = OnStack(assemble, w, time.Now).Run(context.Background(),
		js(t, `export default async function() { await cs.invoke("other", {}); return {statusCode: 200} }`), Input{Tenant: "acme"})
	if err != nil || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, "capabilities.invoke") {
		t.Fatalf("a function the manifest does not list: %+v (%v)", res.Invocation.Error, err)
	}
	_, err = noInvoker{}.InvokeFunction(context.Background(), domain.InvocationRequest{}, domain.FunctionCall{})
	if !errors.Is(err, ErrNoInvoke) || errors.Is(err, ErrOffline) {
		t.Fatalf("the error of a call of cs.invoke is %v", err)
	}
}

// invokerFunc is an invoker that reports its calls.
type invokerFunc func()

func (f invokerFunc) InvokeFunction(context.Context, domain.InvocationRequest, domain.FunctionCall) (domain.InvocationResult, error) {
	f()
	return domain.InvocationResult{Status: "success"}, nil
}

// The requests of a function on a stack are held to the egress policy of
// its tenant, besides the hosts of its manifest: a host the policy refuses
// is refused before anything is sent, with the code of the policy.
func TestOnAStackRequestsAreHeldToTheEgressPolicy(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte("hello"))
	}))
	defer server.Close()
	// The function and its requests get the time a loaded machine may take.
	manifest := strings.NewReplacer("%d", "20000", `"api.example.com"`, `"127.0.0.1"`, `"timeoutMs":1000`, `"timeoutMs":10000`).Replace(jsManifest)
	f := function(t, manifest, map[string][]byte{"function.js": []byte(`export default async function(event) {
  const res = await cs.http.fetch(event.url);
  return {statusCode: res.status, body: res.text()};
}`)})
	// The server of the test is on this machine, which a run does not reach
	// unless the wiring says so.
	runner := OnStack(assemble, runtime.Wiring{AllowPrivateHosts: true}, time.Now)
	fetch := func(policy *egress.Policy) Result {
		t.Helper()
		in := Input{Tenant: "acme", Event: map[string]any{"url": server.URL}}
		if policy != nil {
			matcher, err := egress.Compile(*policy)
			if err != nil {
				t.Fatal(err)
			}
			in.Egress = matcher
		}
		res, err := runner.Run(context.Background(), f, in)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	for name, policy := range map[string]*egress.Policy{
		"no policy":                  nil,
		"a policy that lists it":     {AllowedHosts: []string{"127.0.0.1"}, DefaultDeny: true},
		"a policy that denies other": {DeniedHosts: []string{"bad.example.com"}},
	} {
		if inv := fetch(policy).Invocation; inv.Status != "success" || inv.Result == nil || inv.Result.Body != "hello" {
			t.Fatalf("%s: got %+v %+v", name, inv, inv.Error)
		}
	}
	before := requests.Load()
	for name, policy := range map[string]*egress.Policy{
		"a policy that lists another host": {AllowedHosts: []string{"api.example.com"}, DefaultDeny: true},
		"a policy that denies it":          {DeniedHosts: []string{"127.0.0.1"}},
	} {
		inv := fetch(policy).Invocation
		if inv.Status != "error" || inv.Error == nil || inv.Error.Type != "EgressDenied" || !strings.Contains(inv.Error.Message, "CS_EGRESS_DENIED") {
			t.Fatalf("%s: got %+v %+v", name, inv, inv.Error)
		}
	}
	if requests.Load() != before {
		t.Fatal("a request the policy refuses was sent")
	}
	// Without the word of the wiring the address of this machine is refused,
	// as the platform refuses it.
	res, err := OnStack(assemble, runtime.Wiring{}, time.Now).Run(context.Background(), f, Input{Tenant: "acme", Event: map[string]any{"url": server.URL}})
	if err != nil || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, "private ip denied") {
		t.Fatalf("a private address: %+v %+v (%v)", res.Invocation, res.Invocation.Error, err)
	}
}

// heartbeats counts the heartbeats that reach Cadence.
type heartbeats struct{ recorded atomic.Int32 }

func (h *heartbeats) RecordActivityTaskHeartbeat(context.Context, []byte, []byte) (bool, error) {
	h.recorded.Add(1)
	return false, nil
}

// A heartbeat fails on a stack as it does offline: a local run is no
// activity of Cadence, whatever the wiring reaches.
func TestAHeartbeatFailsOnAStackAsOffline(t *testing.T) {
	f := js(t, `export default async function() { cs.cadence.heartbeat({step: 1}); return {statusCode: 200} }`)
	cadence := &heartbeats{}
	for name, runner := range map[string]*Runner{
		"offline":    Offline(assemble, time.Now),
		"on a stack": OnStack(assemble, runtime.Wiring{Cadence: cadence}, time.Now),
	} {
		for trigger, want := range map[string]string{TriggerAPI: "cadence heartbeat only for cadence trigger", TriggerCadence: "the invocation has no task token"} {
			res, err := runner.Run(context.Background(), f, Input{Trigger: trigger})
			if err != nil || res.Invocation.Status != "error" || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, want) {
				t.Errorf("%s, trigger %s: got %+v %+v (%v), want %q", name, trigger, res.Invocation, res.Invocation.Error, err, want)
			}
		}
	}
	if n := cadence.recorded.Load(); n != 0 {
		t.Fatalf("%d heartbeats reached Cadence", n)
	}
}
