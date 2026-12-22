package runtime

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// statefulBundle is a function that keeps state in its own variables, in
// those of a module it imports, on the global object and on the builtins,
// and answers with what it found of all of them before it changed them.
func statefulBundle(t *testing.T) []byte {
	t.Helper()
	manifest := importTestManifest(map[string]domain.ManifestImport{"counter": {Path: "lib/counter.js"}})
	return freezeBundle(t, manifest, map[string][]byte{
		"function.js": []byte(`
import { bump } from "counter"
let calls = 0
const seen = []
export default function handle(event) {
  calls++
  seen.push(event.n)
  const found = {
    calls: calls,
    seen: seen.slice(),
    module: bump(),
    global: typeof globalThis.leftBehind,
    builtin: typeof Array.prototype.leftBehind,
    json: typeof JSON.leftBehind,
  }
  globalThis.leftBehind = event.n
  Array.prototype.leftBehind = function () { return event.n }
  JSON.leftBehind = event.n
  return { statusCode: 200, body: JSON.stringify(found) }
}
`),
		"lib/counter.js": []byte(`
let count = 0
export function bump() { count++; return count }
`),
	})
}

// runFound runs the function of raw with the event {n} and returns what it
// answered with.
func runFound(t *testing.T, runner *Runner, raw []byte, n int) map[string]any {
	t.Helper()
	found, err := tryFound(t, runner, raw, n)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func tryFound(t *testing.T, runner *Runner, raw []byte, n int) (map[string]any, error) {
	out := runner.Execute(t.Context(), raw, invocationReq("api", map[string]any{"n": n}, time.Now().Add(5*time.Second)))
	if out.Status != "success" {
		return nil, fmt.Errorf("run %d: %s %+v", n, out.Status, out.Error)
	}
	var found map[string]any
	if err := json.Unmarshal([]byte(out.Result.Body), &found); err != nil {
		return nil, fmt.Errorf("run %d answered %q: %w", n, out.Result.Body, err)
	}
	return found, nil
}

// Every invocation runs the compiled code in a runtime of its own: nothing
// one invocation leaves behind reaches the next, be it in the variables of
// function.js or of a module it imports, on the global object or on the
// builtins.
func TestAnInvocationFindsNothingOfTheLastOne(t *testing.T) {
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	raw := statefulBundle(t)
	want := map[string]any{"calls": 1.0, "module": 1.0, "global": "undefined", "builtin": "undefined", "json": "undefined"}
	for n := 1; n <= 3; n++ {
		found := runFound(t, runner, raw, n)
		for key, value := range want {
			if found[key] != value {
				t.Fatalf("run %d found %s = %v, want %v: %v", n, key, found[key], value, found)
			}
		}
		if seen, _ := json.Marshal(found["seen"]); string(seen) != fmt.Sprintf("[%d]", n) {
			t.Fatalf("run %d found the events %s", n, seen)
		}
	}
}

// Invocations that run the same compiled code at once share nothing either.
func TestInvocationsOfTheSameCodeRunApart(t *testing.T) {
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	raw := statefulBundle(t)
	runFound(t, runner, raw, 0)
	var wg sync.WaitGroup
	for n := 1; n <= 8; n++ {
		wg.Go(func() {
			for range 5 {
				found, err := tryFound(t, runner, raw, n)
				if err != nil {
					t.Error(err)
					return
				}
				if found["calls"] != 1.0 || found["module"] != 1.0 || found["global"] != "undefined" {
					t.Errorf("run %d found %v", n, found)
				}
			}
		})
	}
	wg.Wait()
}

// The code of a function and of the modules it imports is compiled once
// for its content, in the cache the program gave the runtime, and every
// later invocation runs what was compiled.
func TestTheCodeOfAFunctionIsCompiledOnce(t *testing.T) {
	code := NewCodeCache(DefaultCodeCacheBytes)
	runner := New(Wiring{Code: code}, nil)
	raw := statefulBundle(t)
	for n := 1; n <= 3; n++ {
		runFound(t, runner, raw, n)
	}
	// function.js and lib/counter.js, each compiled at the first run.
	if stats := code.Stats(); stats.Entries != 2 || stats.Misses != 2 || stats.Hits != 4 {
		t.Fatalf("after three runs the cache has %+v", stats)
	}

	// Another version is other code.
	other := buildBundle(t, baseManifest(), `export default function () { return { statusCode: 200, body: "other" } }`)
	if out := runner.Execute(t.Context(), other, invocationReq("api", nil, time.Now().Add(5*time.Second))); out.Status != "success" || out.Result.Body != "other" {
		t.Fatalf("the other version answered %s %+v %+v", out.Status, out.Result, out.Error)
	}
	if stats := code.Stats(); stats.Entries != 3 || stats.Misses != 3 {
		t.Fatalf("after another version the cache has %+v", stats)
	}
}

// A function whose code does not compile fails as it always did, and is
// not kept.
func TestCodeThatDoesNotCompileFailsAtEveryInvocation(t *testing.T) {
	code := NewCodeCache(DefaultCodeCacheBytes)
	runner := New(Wiring{Code: code}, nil)
	raw := buildBundle(t, baseManifest(), `export default function ( { return 1 }`)
	for range 2 {
		out := runner.Execute(t.Context(), raw, invocationReq("api", nil, time.Now().Add(5*time.Second)))
		if out.Status != "error" || out.ResolvedCode != cserrors.CSRuntimeException || out.Error == nil ||
			out.Error.Type != ErrorTypeException || !strings.HasPrefix(out.Error.Message, "SyntaxError: ") {
			t.Fatalf("the function failed with %s %s %+v", out.Status, out.ResolvedCode, out.Error)
		}
	}
	if stats := code.Stats(); stats.Entries != 0 {
		t.Fatalf("code that does not compile was kept: %+v", stats)
	}
}

// A module whose bytes are not those the import map names is refused, also
// after the module the import map names was compiled and kept.
func TestAModuleIsCheckedBeforeItsCompiledCodeIsUsed(t *testing.T) {
	code := NewCodeCache(DefaultCodeCacheBytes)
	runner := New(Wiring{Code: code}, nil)
	manifest := importTestManifest(map[string]domain.ManifestImport{"util": {Path: "lib/util.js"}})
	raw, _ := json.Marshal(manifest)
	uploaded := map[string][]byte{
		"function.js":   []byte("import { value as v } from \"util\"\nexport default function () { return { statusCode: 200, body: String(v) } }\n"),
		"lib/util.js":   []byte(`export const value = 1;`),
		"manifest.json": raw,
	}
	resolved, err := bundle.NewResolver(bundle.ResolverOptions{}).Resolve(t.Context(), manifest, uploaded)
	if err != nil {
		t.Fatal(err)
	}
	good, _, _, err := bundle.BuildCanonical(resolved.Files)
	if err != nil {
		t.Fatal(err)
	}
	if out := runner.Execute(t.Context(), good, invocationReq("api", nil, time.Now().Add(5*time.Second))); out.Status != "success" || out.Result.Body != "1" {
		t.Fatalf("the module as frozen answered %s %+v %+v", out.Status, out.Result, out.Error)
	}
	resolved.Files[resolved.ImportMap.Imports["util"].Path] = []byte(`export const value = 999;`)
	tampered, _, _, err := bundle.BuildCanonical(resolved.Files)
	if err != nil {
		t.Fatal(err)
	}
	if out := runner.Execute(t.Context(), tampered, invocationReq("api", nil, time.Now().Add(5*time.Second))); out.ResolvedCode != cserrors.CSImportNotFound {
		t.Fatalf("a module that is not what the import map names ran: %s %s %+v", out.Status, out.ResolvedCode, out.Error)
	}
}
