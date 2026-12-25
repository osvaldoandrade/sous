package cli

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/runtime/types"
)

func TestFnInit(t *testing.T) {
	tests := []struct {
		args      []string
		runtime   string
		wantFiles []string
	}{
		{nil, "cs-js", []string{"README.md", "cs.d.ts", "function.js", "manifest.json"}},
		{[]string{"--runtime", "js", "--template", "scheduled-job"}, "cs-js", []string{"README.md", "cs.d.ts", "function.js", "manifest.json"}},
		{[]string{"--runtime", "python"}, "cs-python", []string{"README.md", "cs.pyi", "function.py", "manifest.json"}},
		{[]string{"--runtime", "cs-python"}, "cs-python", []string{"README.md", "cs.pyi", "function.py", "manifest.json"}},
		{[]string{"--runtime", "wasm"}, "cs-wasm", []string{"Cargo.toml", "README.md", "manifest.json", "src/lib.rs"}},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			h := newHarness(t)
			dir := filepath.Join(t.TempDir(), "greeter")
			var got initialized
			out := h.ok(append([]string{"fn", "init", dir, "-o", "json"}, tt.args...)...)
			if err := json.Unmarshal([]byte(out), &got); err != nil {
				t.Fatal(err)
			}
			if got.Runtime != tt.runtime || !reflect.DeepEqual(got.Files, tt.wantFiles) {
				t.Fatalf("got %+v", got)
			}
			for _, f := range tt.wantFiles {
				if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
					t.Errorf("%s: %v", f, err)
				}
			}
			manifest, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
			if !strings.Contains(string(manifest), `"name": "greeter"`) || !strings.Contains(string(manifest), `"runtime": "`+tt.runtime+`"`) {
				t.Fatalf("manifest.json:\n%s", manifest)
			}
		})
	}
	h := newHarness(t)
	// A function in Rust depends on the crate of the release of the CLI.
	rust := filepath.Join(t.TempDir(), "rusty")
	h.ok("fn", "init", rust, "--runtime", "wasm")
	if cargo, _ := os.ReadFile(filepath.Join(rust, "Cargo.toml")); !strings.Contains(string(cargo), `sous-function = "9.9.9"`) || !strings.Contains(string(cargo), `name = "rusty"`) {
		t.Fatalf("Cargo.toml:\n%s", cargo)
	}
	dir := filepath.Join(t.TempDir(), "fn")
	h.ok("fn", "init", dir)
	if got, _ := os.ReadFile(filepath.Join(dir, "cs.d.ts")); string(got) != string(types.JavaScript) {
		t.Fatal("cs.d.ts is not the declarations of cs-js")
	}
	if r := h.run("fn", "init", dir, "--runtime", "python", "--template", "codeq-consumer"); r.code != 1 || !strings.Contains(r.stderr, "use one of http-handler") {
		t.Fatalf("an unknown template of a runtime: %d %q", r.code, r.stderr)
	}
}

// The function of a directory named "." is named after the directory, as a
// deploy of it without a name would name it, and not ".".
func TestFnInitOfTheWorkingDirectoryNamesItAfterTheDirectory(t *testing.T) {
	h := newHarness(t)
	dir := filepath.Join(t.TempDir(), "greeter")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	h.ok("fn", "init", ".")
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil || !strings.Contains(string(manifest), `"name": "greeter"`) {
		t.Fatalf("manifest.json (%v):\n%s", err, manifest)
	}
}

func TestFnInitList(t *testing.T) {
	h := newHarness(t)
	var entries []templateEntry
	if err := json.Unmarshal([]byte(h.ok("fn", "init", "--list", "-o", "json")), &entries); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, e := range entries {
		seen[e.Runtime+"/"+e.Name] = e.Description != ""
	}
	for _, want := range []string{"cs-js/http-handler", "cs-js/scheduled-job", "cs-js/cadence-activity", "cs-js/codeq-consumer", "cs-python/http-handler", "cs-wasm/http-handler"} {
		if !seen[want] {
			t.Errorf("%s is not listed with its description", want)
		}
	}
	if out := h.ok("fn", "init", "--list"); !strings.HasPrefix(out, "RUNTIME ") || !strings.Contains(out, " TEMPLATE ") {
		t.Errorf("text: %q", out)
	}
}

// writeJS writes a cs-js function whose handler is body.
func writeJS(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "manifest.json"), `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
"limits":{"timeoutMs":2000,"memoryMb":64,"maxConcurrency":1},
"capabilities":{"kv":{"prefixes":["k:"],"ops":["get"]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}}}`)
	writeFile(t, filepath.Join(dir, "function.js"), "export default async function(event, ctx) {"+body+"}")
	return dir
}

// cs fn test prints what cs invoke prints, and ends as cs invoke ends.
func TestFnTest(t *testing.T) {
	echo := writeJS(t, `cs.log.info("got " + JSON.stringify(event)); return {statusCode: 200, body: JSON.stringify({event, trigger: ctx.trigger.type, env: cs.env.get("A")})}`)
	eventFile := filepath.Join(t.TempDir(), "event.json")
	writeFile(t, eventFile, `{"from":"file"}`)
	tests := []struct {
		name     string
		stdin    string
		args     []string
		wantBody string
	}{
		{"no event", "", []string{}, `"event":{}`},
		{"inline", "", []string{"--data", `{"from":"flag"}`}, `"event":{"from":"flag"}`},
		{"a file", "", []string{"--event", eventFile}, `"event":{"from":"file"}`},
		{"standard input", `{"from":"stdin"}`, []string{"--event", "-"}, `"event":{"from":"stdin"}`},
		{"a trigger", "", []string{"--trigger", "schedule"}, `"trigger":"schedule"`},
		{"variables", "", []string{"--env", "A=1", "--env", "B=2"}, `"env":"1"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.stdin = tt.stdin
			r := h.run(append([]string{"fn", "test", echo, "-o", "json"}, tt.args...)...)
			var res api.InvokeResult
			if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || r.code != 0 {
				t.Fatalf("exit %d, %v:\n%s%s", r.code, err, r.stdout, r.stderr)
			}
			if res.Status != "success" || res.Result == nil || !strings.Contains(res.Result.Body, tt.wantBody) {
				t.Fatalf("got %+v", res)
			}
			if !strings.Contains(r.stderr, `[info] got `) {
				t.Fatalf("the log is not on standard error: %q", r.stderr)
			}
		})
	}
	h := newHarness(t)
	if got := h.ok("fn", "test", echo); !strings.Contains(got, ": success in ") || !strings.Contains(got, "\n200\n") {
		t.Fatalf("text: %q", got)
	}
}

func TestFnTestOfAFunctionThatFails(t *testing.T) {
	h := newHarness(t)
	r := h.run("fn", "test", writeJS(t, `throw new Error("boom")`), "-o", "json")
	if r.code != failure.ExitFunction {
		t.Fatalf("exit %d: %s%s", r.code, r.stdout, r.stderr)
	}
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil || res.Status != "error" {
		t.Fatalf("stdout %q", r.stdout)
	}
	var report failure.Report
	if err := json.Unmarshal([]byte(r.stderr), &report); err != nil || report.Error.ActivationID != res.ActivationID || !strings.Contains(report.Error.Cause, "boom") {
		t.Fatalf("stderr %q", r.stderr)
	}
	// Offline, the services of the platform fail and say so.
	r = h.run("fn", "test", writeJS(t, `await cs.kv.get("k:1"); return {statusCode: 200}`))
	if r.code != failure.ExitFunction || !strings.Contains(r.stderr, "cs.kv.get is not available") || !strings.Contains(r.stderr, "cs fn deploy and cs invoke") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

func TestFnTestUsage(t *testing.T) {
	fn := writeJS(t, `return {statusCode: 200}`)
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"fn", "test", t.TempDir()}, "no manifest.json in"},
		{[]string{"fn", "test", fn, "--data", "{"}, "the event is not JSON"},
		{[]string{"fn", "test", fn, "--data", "{}", "--event", "e.json"}, "not both"},
		{[]string{"fn", "test", fn, "--event", "missing.json"}, "could not read the event from missing.json"},
		{[]string{"fn", "test", fn, "--trigger", "email"}, `unknown trigger "email"`},
		{[]string{"fn", "test", fn, "--env", "NOEQUALS"}, `--env "NOEQUALS": write NAME=VALUE`},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			r := newHarness(t).run(tt.args...)
			if r.code != failure.ExitUsage || !strings.Contains(r.stderr, tt.want) {
				t.Fatalf("exit %d: %q", r.code, r.stderr)
			}
		})
	}
}

func TestFnTestOfEveryRuntime(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	h := newHarness(t)
	dir := filepath.Join(t.TempDir(), "py")
	h.ok("fn", "init", dir, "--runtime", "python")
	var res api.InvokeResult
	if err := json.Unmarshal([]byte(h.ok("fn", "test", dir, "--data", `{"k":"v"}`, "-o", "json")), &res); err != nil || res.Status != "success" || !strings.Contains(res.Result.Body, `"k": "v"`) {
		t.Fatalf("got %+v %v", res, err)
	}
}
