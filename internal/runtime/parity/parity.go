package parity

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// Suite orchestrates the (runtime × fixture) matrix. It is intentionally
// a value type with explicit slices instead of a fluent builder: the
// goal is for `go test ./internal/runtime/parity/...` to print the
// matrix verbatim and for new fixtures / new runtimes to plug in with a
// single-line edit.
//
// Runtimes defaults to every runtime the manifest accepts (the names of
// runtime.Placeholders) at Run time when nil. Fixtures must be loaded explicitly via LoadFixtures — the suite
// does not own a default fixtures path so unit tests and the CLI can
// reuse the same type without a hidden global.
//
// The Suite is the central type referenced by wiki/Development-Tools-Parity-Harness.md
// "Runtime parity harness": a fixture either passes for every
// registered runtime or the build fails, and the runtimes that ran it agree
// on its Outcome.
type Suite struct {
	// Runtimes is the set of runtime slugs to dispatch fixtures
	// against. When empty, the suite takes every runtime the manifest
	// accepts, so a runtime joins the matrix as soon as its name does.
	Runtimes []string

	// Fixtures is the corpus to execute. Order is preserved so
	// LoadFixtures' sorted output produces deterministic subtest names.
	Fixtures []*Fixture

	// NewRunner constructs the runtime adapter under test, once for each
	// cell, so that no cell sees the keys another wrote. The default
	// returns the in-process cs-js runner with conservative limits, which
	// runs cs-js alone; only a command or a test may wire the other
	// runtimes (internal/archtest), so the tests of this package inject
	// the real runner of each.
	NewRunner func(runtimeName string) Executor

	// Unavailable names the runtimes that cannot run here, with why, such
	// as cs-python without a python3: their cells are skipped.
	Unavailable map[string]string
}

// Executor is the narrow surface the parity harness needs from a
// runtime adapter: runtime.Runner.Execute, which the runner of cs-js, of
// cs-python and of cs-wasm each have.
type Executor interface {
	Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) runtime.ExecutionOutput
}

// CellResult is one (runtime, fixture) outcome. The Skipped flag lets
// the matrix report cells where the fixture did not declare guest code
// for the runtime, or the runtime cannot run here — those cells are not
// failures but they are visible in the per-runtime tally so engineers know
// what is and isn't covered.
type CellResult struct {
	Runtime    string
	Fixture    string
	Skipped    bool
	Reason     string
	Mismatches []Mismatch
	Err        error
	// Outcome is what the invocation came to, for a cell that ran.
	Outcome *Outcome
}

// Passed reports whether the cell ran cleanly. A skipped cell counts as
// passed because the missing-files case is the intentional opt-in for
// future runtimes; cells failing because of harness errors (bundle
// build, manifest marshal) count as failures.
func (c CellResult) Passed() bool {
	return c.Err == nil && len(c.Mismatches) == 0
}

// Run executes the full matrix and returns the per-cell results. The
// caller is expected to surface failures to *testing.T via RunT; Run is
// exposed so the eventual `cs parity` CLI can render a custom report.
func (s *Suite) Run(ctx context.Context) []CellResult {
	runtimes := s.runtimes()
	results := make([]CellResult, 0, len(runtimes)*len(s.Fixtures))
	for _, rt := range runtimes {
		for _, fx := range s.Fixtures {
			results = append(results, s.execCell(ctx, rt, fx))
		}
	}
	return results
}

// RunT is the testing.T-friendly wrapper. Each (runtime, fixture) cell
// becomes a subtest so `go test -run TestSuiteMatrix/cs-js/simple-echo`
// filters down to a single matrix cell — the same idiom the rest of
// the repo uses. Then, under agree/<fixture>, the runtimes that ran a
// fixture are held to the same Outcome.
func (s *Suite) RunT(t *testing.T) {
	t.Helper()
	runtimes := s.runtimes()
	if len(runtimes) == 0 {
		t.Skip("parity: no runtimes registered")
		return
	}
	if len(s.Fixtures) == 0 {
		t.Skip("parity: no fixtures loaded")
		return
	}
	ran := map[string][]CellResult{}
	for _, rt := range runtimes {
		t.Run(rt, func(t *testing.T) {
			for _, fx := range s.Fixtures {
				t.Run(fx.Name, func(t *testing.T) {
					cell := s.execCell(t.Context(), rt, fx)
					switch {
					case cell.Skipped:
						t.Skip(cell.Reason)
					case cell.Err != nil:
						t.Fatalf("%v", cell.Err)
					case len(cell.Mismatches) > 0:
						t.Errorf("parity drift: runtime=%s fixture=%s", rt, fx.Name)
						for _, m := range cell.Mismatches {
							t.Errorf("  - %s", m)
						}
					}
					if cell.Outcome != nil {
						ran[fx.Name] = append(ran[fx.Name], cell)
					}
				})
			}
		})
	}
	t.Run("agree", func(t *testing.T) {
		for _, fx := range s.Fixtures {
			t.Run(fx.Name, func(t *testing.T) {
				cells := ran[fx.Name]
				if len(cells) < 2 {
					t.Skipf("%d runtime ran the fixture", len(cells))
				}
				for _, cell := range cells[1:] {
					for _, d := range cells[0].Outcome.Differences(*cell.Outcome) {
						t.Errorf("%s and %s differ in %s", cells[0].Runtime, cell.Runtime, d)
					}
				}
			})
		}
	})
}

// execCell runs one (runtime, fixture) cell and packages the result.
// Shared between Run (CLI report) and RunT (Go test driver) so the
// dispatch path stays in one place.
func (s *Suite) execCell(ctx context.Context, rt string, fx *Fixture) CellResult {
	cell := CellResult{Runtime: rt, Fixture: fx.Name}
	if !fx.SupportsRuntime(rt) {
		cell.Skipped, cell.Reason = true, "fixture has no "+rt+" implementation"
		return cell
	}
	if why, ok := s.Unavailable[rt]; ok {
		cell.Skipped, cell.Reason = true, why
		return cell
	}
	bundleBytes, err := buildFixtureBundle(fx, rt)
	if err != nil {
		cell.Err = fmt.Errorf("build bundle for runtime=%s fixture=%s: %w", rt, fx.Name, err)
		return cell
	}
	out := s.executor(rt).Execute(runtime.WithEnv(ctx, fx.Env), bundleBytes, buildRequest(fx))
	cell.Mismatches = Compare(fx.Expected, out)
	outcome := OutcomeOf(out)
	cell.Outcome = &outcome
	return cell
}

func (s *Suite) runtimes() []string {
	if len(s.Runtimes) > 0 {
		out := append([]string(nil), s.Runtimes...)
		sort.Strings(out)
		return out
	}
	return runtime.NewRegistry(runtime.Placeholders()...).Names()
}

func (s *Suite) executor(rt string) Executor {
	if s.NewRunner != nil {
		return s.NewRunner(rt)
	}
	return defaultExecutor()
}

// defaultExecutor returns the in-process runner the harness uses when
// the caller does not inject one: the cs-js runner, which refuses a bundle
// of another runtime with CS_RUNTIME_UNSUPPORTED.
func defaultExecutor() Executor {
	return runtime.NewRunner(runtime.NewMemoryKV(), runtime.NopCodeQ{}, 256*1024, 64*1024, 1024*1024)
}

// buildFixtureBundle assembles the canonical bundle for a single
// matrix cell: it picks the per-runtime files, injects the manifest
// (with Runtime overwritten to the matrix's slug), and asks
// bundle.BuildCanonical to do the actual tarring. Returning the raw
// bytes keeps the caller decoupled from bundle's internal layout.
func buildFixtureBundle(fx *Fixture, rt string) ([]byte, error) {
	files := fx.Files[rt]
	if len(files) == 0 {
		return nil, fmt.Errorf("no files for runtime %q", rt)
	}

	manifest := fx.Manifest
	manifest.Runtime = rt
	manifest.Entry = bundle.EntryFile(rt)
	if manifest.Schema == "" {
		manifest.Schema = "cs.function.script.v1"
	}
	if manifest.Handler == "" {
		manifest.Handler = "default"
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		return nil, fmt.Errorf("marshal manifest: %w", err)
	}

	bytesByPath := make(map[string][]byte, len(files)+1)
	for path, content := range files {
		bytesByPath[path] = []byte(content)
	}
	bytesByPath["manifest.json"] = manifestRaw

	out, _, _, err := bundle.BuildCanonical(bytesByPath)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// buildRequest constructs the InvocationRequest the runner sees. The
// fields are filled with deterministic test values so the matrix has no
// hidden dependency on uuid/random sources. DeadlineOffsetMS controls
// the timeout fixture; the default is "manifest TimeoutMS from now".
func buildRequest(fx *Fixture) domain.InvocationRequest {
	offset := fx.DeadlineOffsetMS
	if offset == 0 {
		offset = int64(fx.Manifest.Limits.TimeoutMS)
		if offset == 0 {
			offset = 2000
		}
	}
	deadline := time.Now().Add(time.Duration(offset) * time.Millisecond)
	return domain.InvocationRequest{
		ActivationID: "act-parity-" + fx.Name,
		RequestID:    "req-parity-" + fx.Name,
		Tenant:       "t_parity",
		Namespace:    "parity",
		Ref:          domain.Ref{Function: fx.Name, Version: 1},
		Trigger:      fx.Trigger,
		Principal:    domain.Principal{Sub: "user:parity", Roles: []string{"role:app"}},
		DeadlineMS:   deadline.UnixMilli(),
		Event:        fx.Event,
	}
}
