package spec

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/types"
)

// runtimeKeys are the keys of the runtimes in the contract.
var runtimeKeys = []string{"cs-js@1", "cs-python@1", "cs-wasm@1"}

// offeredBeyondCalls returns what the contract says each runtime offers of
// what is not a host call: the class of failures a function chooses and the
// helpers. Each says, for every runtime, whether it offers it.
func offeredBeyondCalls(t *testing.T) map[string][]string {
	t.Helper()
	_, doc := loadHostContract(t)
	sections := [][]string{{"errors", "functionError"}}
	helpers, _ := doc["helpers"].(map[string]any)
	for _, name := range slices.Sorted(maps.Keys(helpers)) {
		if _, ok := helpers[name].(map[string]any); ok {
			sections = append(sections, []string{"helpers", name})
		}
	}
	out := map[string][]string{}
	for _, path := range sections {
		in := section(t, doc, append(slices.Clone(path), "runtimes")...)
		for _, key := range runtimeKeys {
			about, ok := in[key].(map[string]any)
			offered, said := about["offered"].(bool)
			names, _ := about["names"].([]any)
			switch {
			case !ok || !said:
				t.Errorf("%s does not say whether %s offers it", strings.Join(path, "."), key)
			case offered && len(names) == 0:
				t.Errorf("%s: %s offers it under no name", strings.Join(path, "."), key)
			case !offered && len(names) > 0:
				t.Errorf("%s: %s does not offer it, yet names it %v", strings.Join(path, "."), key, names)
			}
			for _, n := range names {
				out[key] = append(out[key], n.(string))
			}
		}
	}
	for key := range out {
		slices.Sort(out[key])
	}
	return out
}

// declaredJSGlobals reads what cs.d.ts declares besides the host calls:
// the globals but cs, the methods it adds to Uint8Array and cs.CsError.
func declaredJSGlobals(t *testing.T) []string {
	t.Helper()
	source := string(types.JavaScript)
	var out []string
	for _, m := range regexp.MustCompile(`(?m)^declare (?:class|function|var|const|let|namespace) (\w+)`).FindAllStringSubmatch(source, -1) {
		if m[1] != "cs" {
			out = append(out, m[1])
		}
	}
	for prefix, opening := range map[string]string{"Uint8Array.prototype.": "interface Uint8Array<", "Uint8Array.": "interface Uint8ArrayConstructor {"} {
		i := strings.Index(source, opening)
		if i < 0 {
			continue
		}
		body, _, found := strings.Cut(source[i:], "\n}")
		if !found {
			t.Fatalf("cs.d.ts does not close %q", opening)
		}
		for _, m := range regexp.MustCompile(`(?m)^  (\w+)\(`).FindAllStringSubmatch(body, -1) {
			out = append(out, prefix+m[1])
		}
	}
	if regexp.MustCompile(`(?m)^  const CsError: `).MatchString(source) {
		out = append(out, "cs.CsError")
	}
	slices.Sort(out)
	return out
}

// What cs-js offers besides the host calls is what the contract names for it,
// and cs.d.ts declares it; the tests of internal/runtime/types hold cs.d.ts
// to what the runtime gives. The other runtimes offer none of it yet.
func TestCsJSOffersWhatTheContractNames(t *testing.T) {
	offered := offeredBeyondCalls(t)
	if got, want := offered["cs-js@1"], declaredJSGlobals(t); !slices.Equal(got, want) {
		t.Errorf("cs-js: the contract names %v, cs.d.ts declares %v", got, want)
	}
}

// The codes a host call fails with, and whether calling again may succeed,
// are those of runtime.HostCallErrorCodes, which the runtimes give the
// function.
func TestTheHostCallErrorsAreTheRuntimes(t *testing.T) {
	_, doc := loadHostContract(t)
	codes := section(t, doc, "errors", "hostCalls", "codes")
	inGo := runtime.HostCallErrorCodes()
	for code, about := range codes {
		retryable, _ := about.(map[string]any)["retryable"].(bool)
		if got, ok := inGo[cserrors.Code(code)]; !ok || got != retryable {
			t.Errorf("%s: the contract says retryable %v, the runtime %v (listed: %v)", code, retryable, got, ok)
		}
	}
	for code := range inGo {
		if _, ok := codes[string(code)]; !ok {
			t.Errorf("the runtime gives %s, which the contract does not list", code)
		}
	}
}
