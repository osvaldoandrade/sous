package types

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
)

func manifest(runtimeName, entry string) []byte {
	m := domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: runtimeName, Entry: entry, Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 3000, MemoryMB: 64, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"x:"}, Ops: []string{"get"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
		},
	}
	raw, _ := json.Marshal(m)
	return raw
}

func request() domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: "act-1", RequestID: "req-1", Tenant: "acme", Namespace: "default",
		Ref:        domain.Ref{Function: "probe", Version: 1},
		Trigger:    domain.Trigger{Type: "api", Source: map[string]any{}},
		Principal:  domain.Principal{Sub: "user:1", Roles: []string{"role:app"}},
		DeadlineMS: time.Now().Add(3 * time.Second).UnixMilli(),
		Event:      map[string]any{},
	}
}

// declaredFunctions reads the functions cs.d.ts declares in namespace cs
// and in the namespaces in it, as "invoke" and "kv.get".
func declaredFunctions(t *testing.T) []string {
	t.Helper()
	namespaceRe := regexp.MustCompile(`^\s*(?:declare\s+)?namespace\s+(\w+)\s*\{`)
	functionRe := regexp.MustCompile(`^\s*function\s+(\w+)\s*\(`)
	var stack, out []string
	for _, line := range strings.Split(string(JavaScript), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "//") || strings.HasPrefix(trimmed, "*") || strings.HasPrefix(trimmed, "/*") {
			continue
		}
		if m := namespaceRe.FindStringSubmatch(line); m != nil {
			stack = append(stack, m[1])
			continue
		}
		if trimmed == "}" && len(stack) > 0 {
			stack = stack[:len(stack)-1]
			continue
		}
		if m := functionRe.FindStringSubmatch(line); m != nil && len(stack) > 0 && stack[0] == "cs" {
			out = append(out, strings.Join(append(stack[1:len(stack):len(stack)], m[1]), "."))
		}
	}
	sort.Strings(out)
	return out
}

// declaredFields reads the field names of an interface or TypedDict.
func declaredFields(t *testing.T, source []byte, opening string) []string {
	t.Helper()
	i := strings.Index(string(source), opening)
	if i < 0 {
		t.Fatalf("no %q", opening)
	}
	field := regexp.MustCompile(`^\s*(\w+)\??:`)
	var out []string
	for _, line := range strings.Split(string(source[i:]), "\n")[1:] {
		trimmed := strings.TrimSpace(line)
		if trimmed == "}" || trimmed == "" && strings.HasPrefix(opening, "class") {
			break
		}
		if strings.HasPrefix(trimmed, "class ") {
			break
		}
		if m := field.FindStringSubmatch(line); m != nil {
			out = append(out, m[1])
		}
	}
	sort.Strings(out)
	return out
}

// A cs-js function sees exactly what cs.d.ts declares: the same functions
// under cs, and the same fields of its context.
func TestCsDTSDeclaresWhatCsJSGives(t *testing.T) {
	code := `export default async function (event, ctx) {
  const fns = [];
  for (const ns of Object.keys(cs)) {
    // cs.CsError is a class, which the test of the globals checks.
    if (cs[ns] === CsError) continue;
    if (typeof cs[ns] === "function") { fns.push(ns); continue; }
    for (const fn of Object.keys(cs[ns])) {
      if (typeof cs[ns][fn] === "function") fns.push(ns + "." + fn);
    }
  }
  return { statusCode: 200, body: JSON.stringify({ fns: fns.sort(), ctx: Object.keys(ctx).sort() }) };
}`
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(code), "manifest.json": manifest("cs-js", "function.js")})
	if err != nil {
		t.Fatal(err)
	}
	out := runtime.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024).Execute(t.Context(), b, request())
	if out.Status != "success" {
		t.Fatalf("%s: %+v", out.Status, out.Error)
	}
	var got struct {
		Fns []string `json:"fns"`
		Ctx []string `json:"ctx"`
	}
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	if want := declaredFunctions(t); !reflect.DeepEqual(got.Fns, want) {
		t.Errorf("the runtime gives %v, cs.d.ts declares %v", got.Fns, want)
	}
	if want := declaredFields(t, JavaScript, "interface CsContext {"); !reflect.DeepEqual(got.Ctx, want) {
		t.Errorf("ctx has %v, CsContext declares %v", got.Ctx, want)
	}
}

// declaredGlobals reads the globals cs.d.ts declares, and the methods it
// adds to Uint8Array, as "Uint8Array.fromBase64" and
// "Uint8Array.prototype.toBase64", and cs.CsError.
func declaredGlobals(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, m := range regexp.MustCompile(`(?m)^declare (?:class|function|var|const|let|namespace) (\w+)`).FindAllStringSubmatch(string(JavaScript), -1) {
		out = append(out, m[1])
	}
	for name, opening := range map[string]string{"Uint8Array.prototype.": "interface Uint8Array<", "Uint8Array.": "interface Uint8ArrayConstructor {"} {
		if !strings.Contains(string(JavaScript), opening) {
			continue
		}
		for _, member := range declaredMembers(t, opening) {
			out = append(out, name+member)
		}
	}
	if regexp.MustCompile(`(?m)^  const CsError: `).Match(JavaScript) {
		out = append(out, "cs.CsError")
	}
	sort.Strings(out)
	return out
}

// declaredMembers reads the names of the fields and methods of the
// interface that opening starts.
func declaredMembers(t *testing.T, opening string) []string {
	t.Helper()
	i := strings.Index(string(JavaScript), opening)
	if i < 0 {
		t.Fatalf("no %q", opening)
	}
	member := regexp.MustCompile(`^  (?:readonly )?(\w+)\??[:(]`)
	var out []string
	for _, line := range strings.Split(string(JavaScript[i:]), "\n")[1:] {
		if strings.TrimSpace(line) == "}" {
			break
		}
		if m := member.FindStringSubmatch(line); m != nil {
			out = append(out, m[1])
		}
	}
	sort.Strings(out)
	return out
}

// A cs-js function has exactly the globals ECMAScript gives goja and those
// cs.d.ts declares: cs, CsError and the helpers, and the methods cs.d.ts adds
// to Uint8Array.
func TestCsDTSDeclaresTheGlobalsCsJSAdds(t *testing.T) {
	builtins, err := goja.New().RunString(`Object.getOwnPropertyNames(globalThis)`)
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]bool{}
	for _, name := range builtins.Export().([]any) {
		known[name.(string)] = true
	}
	code := `export default async function () {
  const methods = []
  if (typeof Uint8Array.fromBase64 === "function") methods.push("Uint8Array.fromBase64")
  if (typeof Uint8Array.prototype.toBase64 === "function") methods.push("Uint8Array.prototype.toBase64")
  if (typeof cs.CsError === "function" && cs.CsError === CsError) methods.push("cs.CsError")
  return { statusCode: 200, body: JSON.stringify({ globals: Object.getOwnPropertyNames(globalThis), methods }) }
}`
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(code), "manifest.json": manifest("cs-js", "function.js")})
	if err != nil {
		t.Fatal(err)
	}
	out := runtime.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024).Execute(t.Context(), b, request())
	if out.Status != "success" {
		t.Fatalf("%s: %+v", out.Status, out.Error)
	}
	var got struct {
		Globals []string `json:"globals"`
		Methods []string `json:"methods"`
	}
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	added := got.Methods
	for _, name := range got.Globals {
		// exports and __cs_* are how the runtime loads the module.
		if !known[name] && name != "exports" && !strings.HasPrefix(name, "__cs_") {
			added = append(added, name)
		}
	}
	sort.Strings(added)
	if want := declaredGlobals(t); !slices.Equal(added, want) {
		t.Errorf("the runtime adds %v, cs.d.ts declares %v", added, want)
	}
}

// What cs.http.fetch answers has the fields and methods CsFetchResponse
// declares.
func TestCsDTSDeclaresTheAnswerOfAFetch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	m := domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 3000, MemoryMB: 64, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{}, Ops: []string{}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"127.0.0.1"}, TimeoutMS: 1000},
		},
	}
	raw, _ := json.Marshal(m)
	code := `export default function (event) { return Object.getOwnPropertyNames(cs.http.fetch(event.url)).sort() }`
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(code), "manifest.json": raw})
	if err != nil {
		t.Fatal(err)
	}
	r := runtime.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	r.SetAllowPrivateIPCheck(false) // the test server listens on loopback
	req := request()
	req.Event = map[string]any{"url": srv.URL}
	out := r.Execute(t.Context(), b, req)
	if out.Status != "success" {
		t.Fatalf("%s: %+v", out.Status, out.Error)
	}
	var got []string
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	if want := declaredMembers(t, "interface CsFetchResponse {"); !slices.Equal(got, want) {
		t.Errorf("the answer has %v, CsFetchResponse declares %v", got, want)
	}
}

func TestDeclaredFunctionsAreFound(t *testing.T) {
	got := declaredFunctions(t)
	for _, want := range []string{"kv.get", "codeq.publish", "http.fetch", "log.info", "env.list", "invoke"} {
		if sort.SearchStrings(got, want) == len(got) || got[sort.SearchStrings(got, want)] != want {
			t.Errorf("%s is not among %v", want, got)
		}
	}
}

// declaredPython reads what cs_python.pyi declares the module cs to have: each
// class at its top level, with the methods of its own that do not start with
// an underscore, and each function at its top level, with none. The host
// calls are the functions and the methods of the classes in lower case,
// which are namespaces.
func declaredPython() map[string][]string {
	classRe := regexp.MustCompile(`^class (\w+)\b`)
	functionRe := regexp.MustCompile(`^def ([a-zA-Z]\w*)\(`)
	methodRe := regexp.MustCompile(`^\s+def ([a-zA-Z]\w*)\(`)
	out := map[string][]string{}
	var current string
	for _, line := range strings.Split(string(Python), "\n") {
		if m := classRe.FindStringSubmatch(line); m != nil {
			current = m[1]
			out[current] = []string{}
			continue
		}
		if m := functionRe.FindStringSubmatch(line); m != nil {
			current = ""
			out[m[1]] = []string{}
			continue
		}
		if line != "" && !strings.HasPrefix(line, " ") && !strings.HasPrefix(line, "#") {
			current = ""
		}
		if m := methodRe.FindStringSubmatch(line); m != nil && current != "" {
			out[current] = append(out[current], m[1])
		}
	}
	for name := range out {
		sort.Strings(out[name])
	}
	return out
}

// A cs-python function sees exactly what cs_python.pyi declares: the classes
// of the module cs, with their methods, and the fields of its context.
func TestPythonStubDeclaresWhatCsPythonGives(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	code := `import cs
def handler(event, ctx):
    names = {}
    for name in dir(cs):
        if name.startswith("_"):
            continue
        obj = getattr(cs, name)
        names[name] = sorted(k for k, v in vars(obj).items() if not k.startswith("_") and callable(v))
    return {"names": names, "ctx": sorted(ctx), "all": sorted(cs.__all__)}
`
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.py": []byte(code), "manifest.json": manifest("cs-python", "function.py")})
	if err != nil {
		t.Fatal(err)
	}
	out := python.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024).Execute(t.Context(), b, request())
	if out.Status != "success" {
		t.Fatalf("%s: %+v", out.Status, out.Error)
	}
	var got struct {
		Names map[string][]string `json:"names"`
		Ctx   []string            `json:"ctx"`
		All   []string            `json:"all"`
	}
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	if want := declaredPython(); !reflect.DeepEqual(got.Names, want) {
		t.Errorf("the module cs has\n %v\ncs_python.pyi declares\n %v", got.Names, want)
	}
	public := make([]string, 0, len(got.Names))
	for name := range got.Names {
		public = append(public, name)
	}
	sort.Strings(public)
	if !reflect.DeepEqual(got.All, public) {
		t.Errorf("cs.__all__ is %v, the module has %v", got.All, public)
	}
	if want := declaredFields(t, Python, "class Context(TypedDict):"); !reflect.DeepEqual(got.Ctx, want) {
		t.Errorf("ctx has %v, Context declares %v", got.Ctx, want)
	}
}

func TestDeclaredPythonIsFound(t *testing.T) {
	got := declaredPython()
	for class, want := range map[string][]string{
		"kv":             {"delete", "get", "incr", "set", "set_if"},
		"env":            {"get", "list"},
		"FetchResponse":  {"json", "text"},
		"InvokeResponse": {"json", "text"},
		"invoke":         {},
		"CsError":        {},
		"Context":        {},
	} {
		if !reflect.DeepEqual(got[class], want) {
			t.Errorf("%s declares %v, want %v", class, got[class], want)
		}
	}
}
