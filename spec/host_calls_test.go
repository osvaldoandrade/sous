package spec

import (
	"encoding/json"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/localrun"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/runtime/types"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

// hostCall is a host call of the contract, as far as the tests read it.
type hostCall struct {
	Capability struct {
		KVOp string `json:"kvOp"`
	} `json:"capability"`
	Errors   []string `json:"errors"`
	Runtimes map[string]struct {
		Offered *bool    `json:"offered"`
		Names   []string `json:"names"`
	} `json:"runtimes"`
	Limits map[string]float64 `json:"limits"`
}

func hostCalls(t *testing.T) map[string]hostCall {
	t.Helper()
	raw, err := os.ReadFile("cs.host.v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Calls map[string]hostCall `json:"calls"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	if len(contract.Calls) == 0 {
		t.Fatal("the contract has no host calls")
	}
	return contract.Calls
}

// offeredNames returns the names under which runtime offers the host calls,
// sorted.
func offeredNames(t *testing.T, calls map[string]hostCall, runtimeKey string) []string {
	t.Helper()
	var names []string
	for name, call := range calls {
		in, ok := call.Runtimes[runtimeKey]
		switch {
		case !ok || in.Offered == nil:
			t.Errorf("%s does not say whether %s offers it", name, runtimeKey)
		case *in.Offered && len(in.Names) == 0:
			t.Errorf("%s: %s offers it under no name", name, runtimeKey)
		case !*in.Offered && len(in.Names) > 0:
			t.Errorf("%s: %s does not offer it, yet names it %v", name, runtimeKey, in.Names)
		}
		names = append(names, in.Names...)
	}
	slices.Sort(names)
	return names
}

// declaredJSFunctions reads the functions cs.d.ts declares in namespace cs
// and in the namespaces in it, as "cs.invoke" and "cs.kv.get".
func declaredJSFunctions() []string {
	namespaceRe := regexp.MustCompile(`^\s*(?:declare\s+)?namespace\s+(\w+)\s*\{`)
	functionRe := regexp.MustCompile(`^\s*function\s+(\w+)\s*\(`)
	var stack, out []string
	for _, line := range strings.Split(string(types.JavaScript), "\n") {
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
			out = append(out, strings.Join(append(stack[:len(stack):len(stack)], m[1]), "."))
		}
	}
	slices.Sort(out)
	return out
}

// declaredFields reads the field names of the interface or TypedDict that
// opening starts.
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
		if trimmed == "}" || trimmed == "" || strings.HasPrefix(trimmed, "class ") {
			break
		}
		if m := field.FindStringSubmatch(line); m != nil {
			out = append(out, m[1])
		}
	}
	slices.Sort(out)
	return out
}

// declaredPythonCalls reads the host calls cs_python.pyi declares: the
// functions of the module cs, as "cs.invoke", and the methods of its classes
// in lower case, which are its namespaces, as "cs.kv.get". cs.handler, the
// decorator that marks the handler, calls nothing.
func declaredPythonCalls() []string {
	namespaceRe := regexp.MustCompile(`^class ([a-z]\w*):`)
	functionRe := regexp.MustCompile(`^def ([a-zA-Z]\w*)\(`)
	methodRe := regexp.MustCompile(`^\s+def ([a-zA-Z]\w*)\(`)
	var namespace string
	var out []string
	for _, line := range strings.Split(string(types.Python), "\n") {
		if strings.HasPrefix(line, "class ") {
			namespace = ""
			if m := namespaceRe.FindStringSubmatch(line); m != nil {
				namespace = m[1]
			}
			continue
		}
		if m := functionRe.FindStringSubmatch(line); m != nil {
			namespace = ""
			if m[1] != "handler" {
				out = append(out, "cs."+m[1])
			}
			continue
		}
		if m := methodRe.FindStringSubmatch(line); m != nil && namespace != "" {
			out = append(out, "cs."+namespace+"."+m[1])
		}
	}
	slices.Sort(out)
	return out
}

// Each runtime offers the host calls the contract says it does, under the
// names it gives, and no other: cs-js the functions cs.d.ts declares and
// cs-python those of the module cs that cs_python.pyi declares (which the
// tests of internal/runtime/types hold to what the runtimes give), cs-wasm
// the imports it allows, which are also the imports of its error model.
func TestEachRuntimeOffersTheHostCallsOfTheContract(t *testing.T) {
	calls := hostCalls(t)
	if got, want := offeredNames(t, calls, "cs-js@1"), declaredJSFunctions(); !slices.Equal(got, want) {
		t.Errorf("cs-js: the contract names %v, cs.d.ts declares %v", got, want)
	}
	if got, want := offeredNames(t, calls, "cs-python@1"), declaredPythonCalls(); !slices.Equal(got, want) || len(want) == 0 {
		t.Errorf("cs-python: the contract names %v, cs_python.pyi declares %v", got, want)
	}
	imports := slices.Sorted(slices.Values(wasm.Imports()))
	_, doc := loadHostContract(t)
	named := append(offeredNames(t, calls, "cs-wasm@1"), slices.Collect(maps.Keys(section(t, doc, "runtimes", "cs-wasm@1", "errorImports")))...)
	if slices.Sort(named); !slices.Equal(named, imports) {
		t.Errorf("cs-wasm: the contract names %v, the runtime allows the imports %v", named, imports)
	}
}

// codeConstant matches a code of the platform in internal/errors.
var codeConstant = regexp.MustCompile(`\bCode\s*=\s*"(CS_\w+)"`)

// The codes a host call fails with are codes of the platform, and the
// contract says of each whether making the call again may succeed.
func TestTheHostCallsFailWithCodesOfThePlatform(t *testing.T) {
	_, doc := loadHostContract(t)
	codes := section(t, doc, "errors", "hostCalls", "codes")
	source, err := os.ReadFile("../internal/errors/errors.go")
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]bool{}
	for _, m := range codeConstant.FindAllStringSubmatch(string(source), -1) {
		known[m[1]] = true
	}
	for code, about := range codes {
		if !known[code] {
			t.Errorf("%s is not a code of the platform", code)
		}
		if _, ok := about.(map[string]any)["retryable"].(bool); !ok {
			t.Errorf("%s does not say whether it is retryable", code)
		}
	}
	for name, call := range hostCalls(t) {
		for _, code := range call.Errors {
			if _, ok := codes[code]; !ok {
				t.Errorf("%s fails with %s, which errors.hostCalls does not list", name, code)
			}
		}
	}
}

// The ops of the calls on keys are the ops a manifest may grant, in the
// validator and in the schema of the manifest.
func TestTheKVCallsAreTheOpsOfTheManifest(t *testing.T) {
	var ops []string
	for _, call := range hostCalls(t) {
		if call.Capability.KVOp != "" {
			ops = append(ops, call.Capability.KVOp)
		}
	}
	slices.Sort(ops)
	if want := slices.Sorted(slices.Values(domain.KVOps)); !slices.Equal(ops, want) {
		t.Errorf("the calls on keys need the ops %v, a manifest grants %v", ops, want)
	}
	manifest := loadSchema(t)
	enum := section(t, manifest, "properties", "capabilities", "properties", "kv", "properties", "ops", "items")["enum"].([]any)
	var inSchema []string
	for _, op := range enum {
		inSchema = append(inSchema, op.(string))
	}
	slices.Sort(inSchema)
	if !slices.Equal(ops, inSchema) {
		t.Errorf("the calls on keys need the ops %v, the schema of the manifest has %v", ops, inSchema)
	}
}

// The limits the contract states are the limits of the code.
func TestTheLimitsOfTheHostCallsAreTheCodes(t *testing.T) {
	calls := hostCalls(t)
	manifest := loadSchema(t)
	httpTimeout := section(t, manifest, "properties", "capabilities", "properties", "http", "properties", "timeoutMs")["maximum"].(float64)
	prefixes := section(t, manifest, "properties", "capabilities", "properties", "kv", "properties", "prefixes")["maxItems"].(float64)
	_, doc := loadHostContract(t)
	kvLimits := section(t, doc, "kv", "limits")
	for what, pair := range map[string][2]float64{
		"log maxLogBytes":                  {calls["log"].Limits["maxLogBytes"], runtime.DefaultMaxLogBytes},
		"http.fetch maxResponseBodyBytes":  {calls["http.fetch"].Limits["maxResponseBodyBytes"], egress.MaxResponseBodyBytes},
		"http.fetch maxRedirects":          {calls["http.fetch"].Limits["maxRedirects"], egress.MaxRedirects},
		"http.fetch maxTimeoutMs":          {calls["http.fetch"].Limits["maxTimeoutMs"], httpTimeout},
		"kv maxPrefixes":                   {kvLimits["maxPrefixes"].(float64), prefixes},
		"kv maxInteger":                    {kvLimits["maxInteger"].(float64), domain.MaxKVInteger},
		"kv.incr maxInteger":               {calls["kv.incr"].Limits["maxInteger"], domain.MaxKVInteger},
		"invoke maxEventBytes":             {calls["invoke"].Limits["maxEventBytes"], runtime.MaxInvokeEventBytes},
		"invoke defaultMaxDepth":           {calls["invoke"].Limits["defaultMaxDepth"], config.DefaultInvokeDepth},
		"invoke maxDepth":                  {calls["invoke"].Limits["maxDepth"], config.MaxInvokeDepth},
		"cadence.workflowResult reserveMs": {calls["cadence.workflowResult"].Limits["reserveMs"], float64(runtime.WorkflowResultReserve.Milliseconds())},
	} {
		if pair[0] != pair[1] {
			t.Errorf("%s: the contract says %v, the code %v", what, pair[0], pair[1])
		}
	}
}

// The statuses of cs-wasm are the statuses of its ABI.
func TestTheStatusesOfCsWasmAreItsABIs(t *testing.T) {
	_, doc := loadHostContract(t)
	statuses := section(t, doc, "runtimes", "cs-wasm@1", "statuses")
	var want []string
	for _, s := range wasm.Statuses() {
		want = append(want, strconv.Itoa(int(s)))
	}
	if got := slices.Sorted(maps.Keys(statuses)); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
		t.Errorf("the contract has the statuses %v, the ABI %v", got, want)
	}
}

// The ctx of the contract is the document every runtime gives a function
// (runtime.ContextDoc), for each type of trigger the platform produces, and
// what cs.d.ts and cs_python.pyi declare of it.
func TestTheCtxIsContextDoc(t *testing.T) {
	_, doc := loadHostContract(t)
	schema := section(t, doc, "ctx")
	triggers := section(t, doc, "triggers")
	var produced []string
	for name, about := range triggers {
		if trigger, ok := about.(map[string]any); ok && trigger["produced"] != false {
			produced = append(produced, name)
		}
	}
	slices.Sort(produced)
	local := slices.Sorted(slices.Values(localrun.Triggers()))
	if !slices.Equal(produced, local) {
		t.Errorf("the contract has the triggers %v, cs fn test %v", produced, local)
	}
	var enum []string
	for _, v := range section(t, schema, "properties", "trigger", "properties", "type")["enum"].([]any) {
		enum = append(enum, v.(string))
	}
	if slices.Sort(enum); !slices.Equal(enum, produced) {
		t.Errorf("ctx.trigger.type is one of %v, the triggers are %v", enum, produced)
	}
	for _, trigger := range produced {
		req := domain.InvocationRequest{
			ActivationID: "act-1", Tenant: "acme", Namespace: "default",
			Ref:        domain.Ref{Function: "f", Alias: "prod", Version: 3},
			Trigger:    domain.Trigger{Type: trigger, Source: map[string]any{"attempt": 1, "retry_policy": map[string]any{}}},
			Principal:  domain.Principal{Sub: "user:1", Roles: []string{"role:app"}},
			DeadlineMS: time.Now().UnixMilli(),
		}
		raw, err := json.Marshal(runtime.ContextDoc(req))
		if err != nil {
			t.Fatal(err)
		}
		var ctxDoc map[string]any
		if err := json.Unmarshal(raw, &ctxDoc); err != nil {
			t.Fatal(err)
		}
		if problems := validate(schema, ctxDoc, "ctx"); len(problems) > 0 {
			t.Errorf("%s: the ctx does not pass the contract: %v", trigger, problems)
		}
		if got, want := docPaths(ctxDoc, ""), slices.Sorted(slices.Values(schemaPaths(schema, ""))); !slices.Equal(got, want) {
			t.Errorf("%s: the ctx has %v, the contract %v", trigger, got, want)
		}
	}
	top := slices.Sorted(maps.Keys(section(t, schema, "properties")))
	if got := declaredFields(t, types.JavaScript, "interface CsContext {"); !slices.Equal(got, top) {
		t.Errorf("CsContext of cs.d.ts declares %v, the contract %v", got, top)
	}
	if got := declaredFields(t, types.Python, "class Context(TypedDict):"); !slices.Equal(got, top) {
		t.Errorf("Context of cs_python.pyi declares %v, the contract %v", got, top)
	}
}

// docPaths lists the fields of a JSON document as schemaPaths lists those of
// a schema, sorted; the source of a trigger is open, so its keys are not.
func docPaths(doc map[string]any, prefix string) []string {
	var out []string
	for name, v := range doc {
		out = append(out, prefix+name)
		if sub, ok := v.(map[string]any); ok && prefix+name != "trigger.source" {
			out = append(out, docPaths(sub, prefix+name+".")...)
		}
	}
	slices.Sort(out)
	return out
}
