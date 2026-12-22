package types

import (
	"encoding/json"
	"os/exec"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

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

func TestDeclaredFunctionsAreFound(t *testing.T) {
	got := declaredFunctions(t)
	for _, want := range []string{"kv.get", "codeq.publish", "http.fetch", "log.info", "env.list", "invoke"} {
		if sort.SearchStrings(got, want) == len(got) || got[sort.SearchStrings(got, want)] != want {
			t.Errorf("%s is not among %v", want, got)
		}
	}
}

// A cs-python function sees exactly what cs_python.pyi declares: its
// request, its context and the cs_log builtin.
func TestPythonStubDeclaresWhatCsPythonGives(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	code := `import builtins, json, sys
req = json.load(sys.stdin)
names = sorted(n for n in dir(builtins) if n.startswith("cs_"))
print(json.dumps({"statusCode": 200, "body": json.dumps({"req": sorted(req), "ctx": sorted(req["ctx"]), "builtins": names})}))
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
		Req      []string `json:"req"`
		Ctx      []string `json:"ctx"`
		Builtins []string `json:"builtins"`
	}
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	if want := declaredFields(t, Python, "class Request(TypedDict):"); !reflect.DeepEqual(got.Req, want) {
		t.Errorf("the request has %v, Request declares %v", got.Req, want)
	}
	if want := declaredFields(t, Python, "class Context(TypedDict):"); !reflect.DeepEqual(got.Ctx, want) {
		t.Errorf("ctx has %v, Context declares %v", got.Ctx, want)
	}
	defs := regexp.MustCompile(`(?m)^def (cs_\w+)\(`).FindAllStringSubmatch(string(Python), -1)
	var declared []string
	for _, d := range defs {
		declared = append(declared, d[1])
	}
	if !reflect.DeepEqual(got.Builtins, declared) {
		t.Errorf("the builtins are %v, the stub declares %v", got.Builtins, declared)
	}
}
