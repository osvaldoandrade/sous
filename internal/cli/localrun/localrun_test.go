package localrun

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/fundir"
	"github.com/osvaldoandrade/sous/internal/cli/templates"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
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
"invoke":{"functions":["notify"]}}}`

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
		{`await cs.kv.get("other")`, "prefix"},
		{`await cs.invoke("other")`, "capabilities.invoke"},
	}
	for _, tt := range tests {
		t.Run(tt.call, func(t *testing.T) {
			res := run(t, js(t, "export default async function(event, ctx) { "+tt.call+"; return {statusCode: 200} }"), Input{})
			if res.Invocation.Status != "error" || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, tt.want) {
				t.Fatalf("got %+v", res.Invocation.Error)
			}
			if !strings.HasSuffix(tt.call, `("other")`) && !strings.Contains(res.Invocation.Error.Message, "cs fn deploy and cs invoke") {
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
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get","set","del"]},"codeq":{"publishTopics":["jobs.*"]},"http":{"allowHosts":["api.example.com"],"timeoutMs":1000}}}`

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
		{`cs.kv.get("other")`, "prefix"},
	} {
		t.Run(tt.call, func(t *testing.T) {
			f := function(t, pyManifest, map[string][]byte{"function.py": []byte("import cs\ndef handler(event, ctx):\n    " + tt.call + "\n")})
			res := run(t, f, Input{})
			if res.Invocation.Status != "error" || res.Invocation.Error == nil || !strings.Contains(res.Invocation.Error.Message, tt.want) {
				t.Fatalf("got %+v", res.Invocation.Error)
			}
			if tt.want != "prefix" && !strings.Contains(res.Invocation.Error.Message, "cs fn deploy and cs invoke") {
				t.Fatalf("the error does not say what to do: %q", res.Invocation.Error.Message)
			}
		})
	}
}
