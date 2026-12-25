package parity

import (
	"context"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

// fixturesDir resolves the repo-relative test/parity/fixtures path from
// the parity_test.go file location. The harness lives three levels deep
// (internal/runtime/parity), so the fixtures path is "../../../test/parity/fixtures".
func fixturesDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := goruntime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "test", "parity", "fixtures")
}

// realRunner is the runner of each runtime, as the invoker runs it, with
// keys in memory of its own and no codeQ.
func realRunner(rt string) Executor {
	kv := runtime.NewMemoryKV()
	switch rt {
	case domain.RuntimeCSPython:
		return python.NewRunner(kv, runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	case domain.RuntimeCSWASM:
		return wasm.NewRunner(kv, runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	default:
		return runtime.NewRunner(kv, runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
	}
}

// unavailable are the runtimes that cannot run here: cs-python without a
// python3 on the PATH.
func unavailable() map[string]string {
	out := map[string]string{}
	if _, err := exec.LookPath("python3"); err != nil {
		out[domain.RuntimeCSPython] = "python3 is not installed"
	}
	return out
}

// TestSuiteMatrix is the production entry point: every fixture under
// test/parity/fixtures is loaded and dispatched against every runtime the
// manifest accepts, each through its real runner; then the runtimes that
// ran a fixture are held to the same outcome. Failures produce one
// t.Errorf per drift so a CI run reports the full picture instead of
// one-shotting on the first miss.
func TestSuiteMatrix(t *testing.T) {
	fxs, err := LoadFixtures(fixturesDir(t))
	if err != nil {
		t.Fatalf("load fixtures: %v", err)
	}
	if len(fxs) == 0 {
		t.Fatal("no fixtures discovered — empty corpus would mask a regression")
	}

	suite := &Suite{Fixtures: fxs, NewRunner: realRunner, Unavailable: unavailable()}
	suite.RunT(t)
}

// Every runtime has a function in the corpus for each of the outcomes the
// three must agree on.
func TestTheCorpusCoversTheThreeRuntimes(t *testing.T) {
	fxs, err := LoadFixtures(fixturesDir(t))
	if err != nil {
		t.Fatal(err)
	}
	all := map[string]bool{}
	for _, fx := range fxs {
		if fx.SupportsRuntime(domain.RuntimeCSJS) && fx.SupportsRuntime(domain.RuntimeCSPython) && fx.SupportsRuntime(domain.RuntimeCSWASM) {
			all[fx.Name] = true
		}
	}
	for _, name := range []string{
		"response-json", "response-empty", "response-http", "log-emission", "function-error",
		"kv-incr", "kv-set-if", "env-secrets", "capability-refused", "capability-denied", "timeout",
		"heartbeat-refused", "workflow-domain-refused", "workflow-unreachable",
	} {
		if !all[name] {
			t.Errorf("%s has no function in each of the three runtimes", name)
		}
	}
}

// TestSuiteSkipsRuntimesWithoutFiles asserts the auto-join contract:
// adding a new runtime to the matrix should produce skips, not
// failures, for fixtures that haven't been ported yet. This is the
// guard that lets cs-python / cs-wasm land later without retrofitting
// the entire corpus.
func TestSuiteSkipsRuntimesWithoutFiles(t *testing.T) {
	fx := &Fixture{
		Name: "stub",
		Manifest: domain.Manifest{
			Schema:  "cs.function.script.v1",
			Entry:   "function.js",
			Handler: "default",
			Limits: domain.ManifestLimits{
				TimeoutMS:      1000,
				MemoryMB:       64,
				MaxConcurrency: 1,
			},
			Capabilities: domain.ManifestCapabilities{
				KV:    domain.ManifestKVCaps{Prefixes: []string{"ctr:"}, Ops: []string{"get"}},
				CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
				HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1500},
			},
		},
		Files: map[string]map[string]string{
			"cs-js": {
				"function.js": "export default async function handle() { return { statusCode: 200, body: \"ok\" } }",
			},
		},
		Trigger: domain.Trigger{Type: "api"},
		Event:   map[string]any{},
		Expected: Expected{
			Status: "success",
			ResponseShape: map[string]any{
				"statusCode": float64(200),
				"body":       "ok",
			},
		},
	}

	suite := &Suite{
		Runtimes: []string{"cs-js", "cs-python", "cs-wasm"},
		Fixtures: []*Fixture{fx},
	}
	results := suite.Run(context.Background())
	if len(results) != 3 {
		t.Fatalf("want 3 cells, got %d", len(results))
	}

	seen := map[string]CellResult{}
	for _, r := range results {
		seen[r.Runtime] = r
	}

	if r, ok := seen["cs-js"]; !ok || !r.Passed() || r.Skipped {
		t.Fatalf("cs-js should have passed (not skipped), got %+v", r)
	}
	for _, rt := range []string{"cs-python", "cs-wasm"} {
		r := seen[rt]
		if !r.Skipped {
			t.Fatalf("%s should be skipped because fixture has no files for it, got %+v", rt, r)
		}
		if !r.Passed() {
			t.Fatalf("%s skipped cell must count as passed, got mismatches=%+v err=%v", rt, r.Mismatches, r.Err)
		}
	}
}

// TestLoadFixturesDeterministicOrder asserts the parity harness reads
// fixtures in stable Name order. Fixture ordering matters for the
// upcoming CI per-runtime tally — drift in the tally would be hard to
// diff if Go's directory iteration showed through.
func TestLoadFixturesDeterministicOrder(t *testing.T) {
	fxs, err := LoadFixtures(fixturesDir(t))
	if err != nil {
		t.Fatalf("load fixtures: %v", err)
	}
	for i := 1; i < len(fxs); i++ {
		if fxs[i-1].Name > fxs[i].Name {
			t.Fatalf("fixtures not sorted: %q after %q", fxs[i].Name, fxs[i-1].Name)
		}
	}
}

// A runtime that cannot run here is skipped, with why.
func TestSuiteSkipsUnavailableRuntimes(t *testing.T) {
	fx := &Fixture{Name: "stub", Files: map[string]map[string]string{"cs-python": {"function.py": "x"}}}
	suite := &Suite{Runtimes: []string{"cs-python"}, Fixtures: []*Fixture{fx}, Unavailable: map[string]string{"cs-python": "no python3"}}
	results := suite.Run(t.Context())
	if len(results) != 1 || !results[0].Skipped || results[0].Reason != "no python3" || !results[0].Passed() || results[0].Outcome != nil {
		t.Fatalf("got %+v", results)
	}
}
