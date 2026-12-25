package runtime

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// filesBytes is how many bytes the files of the bundle raw hold.
func filesBytes(t *testing.T, raw []byte) int64 {
	t.Helper()
	files, err := bundle.ExtractTar(raw)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, content := range files {
		total += int64(len(content))
	}
	return total
}

// The bundle of a function is unpacked, its manifest and its import map are
// parsed and its code is hashed by the first invocation alone: those that
// follow find the bundle open. The compiled code is still looked for in the
// code cache at every invocation, which so knows what is in use.
func TestTheBundleOfAFunctionIsReadOnce(t *testing.T) {
	opened := NewOpenBundles(DefaultOpenBundles, DefaultOpenBundleBytes)
	code := NewCodeCache(DefaultCodeCacheBytes)
	runner := New(Wiring{Code: code, Bundles: opened}, nil)
	raw := statefulBundle(t) // function.js and a module it imports
	for n := 1; n <= 3; n++ {
		runFound(t, runner, raw, n)
	}
	want := OpenBundlesStats{
		MaxBundles: DefaultOpenBundles, MaxBytes: DefaultOpenBundleBytes,
		Bundles: 1, Bytes: int64(len(raw)) + filesBytes(t, raw),
		// Unpacked and parsed once, and function.js and the module hashed
		// once each.
		Opens: 1, Hits: 2, Reads: 1, Digests: 2,
	}
	if stats := opened.Stats(); stats != want {
		t.Fatalf("after three invocations the open bundles are %+v, want %+v", stats, want)
	}
	if stats := code.Stats(); stats.Entries != 2 || stats.Misses != 2 || stats.Hits != 4 {
		t.Fatalf("after three invocations the code cache has %+v", stats)
	}

	// Another version is another bundle.
	other := buildBundle(t, baseManifest(), `export default function () { return { statusCode: 200, body: "other" } }`)
	for range 2 {
		if out := runner.Execute(t.Context(), other, invocationReq("api", nil, time.Now().Add(5*time.Second))); out.Status != "success" || out.Result.Body != "other" {
			t.Fatalf("the other version answered %s %+v %+v", out.Status, out.Result, out.Error)
		}
	}
	if stats := opened.Stats(); stats.Bundles != 2 || stats.Opens != 2 || stats.Reads != 2 || stats.Digests != 3 {
		t.Fatalf("after another version the open bundles are %+v", stats)
	}
}

// A runner whose memo keeps nothing reads the bundle at every invocation, as
// every runner did: the same function, the same answers, and the work done
// every time.
func TestARunnerThatKeepsNoBundleOpenReadsItEveryTime(t *testing.T) {
	opened := NewOpenBundles(0, 0)
	runner := New(Wiring{Bundles: opened}, nil)
	raw := statefulBundle(t)
	for n := 1; n <= 3; n++ {
		if found := runFound(t, runner, raw, n); found["calls"] != 1.0 || found["module"] != 1.0 {
			t.Fatalf("run %d found %v", n, found)
		}
	}
	want := OpenBundlesStats{Opens: 3, Reads: 3, Digests: 6}
	if stats := opened.Stats(); stats != want {
		t.Fatalf("after three invocations the open bundles are %+v, want %+v", stats, want)
	}
}

// A function runs whatever the memo keeps of its bundle: one that was let go
// of to make room, or that is larger than everything the memo may keep, is
// read again by the invocation that needs it.
func TestAFunctionRunsWhateverIsKeptOfItsBundle(t *testing.T) {
	one := buildBundle(t, baseManifest(), `export default function () { return { statusCode: 200, body: "one" } }`)
	two := buildBundle(t, baseManifest(), `export default function () { return { statusCode: 200, body: "two" } }`)
	for _, tc := range []struct {
		name   string
		opened *OpenBundles
		// kept is how many bundles stay open, and reads how often the four
		// invocations read a bundle.
		kept  int
		reads uint64
	}{
		{"room for both", NewOpenBundles(2, DefaultOpenBundleBytes), 2, 2},
		{"room for one bundle", NewOpenBundles(1, DefaultOpenBundleBytes), 1, 4},
		{"room for the bytes of one", NewOpenBundles(8, int64(len(one))+filesBytes(t, one)), 1, 4},
		{"room for a bundle, but not for its files", NewOpenBundles(8, int64(len(one))), 0, 4},
		{"room for less than a bundle", NewOpenBundles(8, int64(len(one))-1), 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner := New(Wiring{Bundles: tc.opened}, nil)
			for i, run := range []struct {
				raw  []byte
				want string
			}{{one, "one"}, {two, "two"}, {one, "one"}, {two, "two"}} {
				out := runner.Execute(t.Context(), run.raw, invocationReq("api", nil, time.Now().Add(5*time.Second)))
				if out.Status != "success" || out.Result.Body != run.want {
					t.Fatalf("run %d answered %s %+v %+v, want %s", i, out.Status, out.Result, out.Error, run.want)
				}
			}
			if stats := tc.opened.Stats(); stats.Bundles != tc.kept || stats.Reads != tc.reads || stats.Bytes > stats.MaxBytes {
				t.Fatalf("after four invocations of two bundles the open bundles are %+v, want %d kept and %d read", stats, tc.kept, tc.reads)
			}
		})
	}
}

// outcomeOf is what an invocation answered or failed with, but for how long
// it took.
func outcomeOf(out ExecutionOutput) string {
	return fmt.Sprintf("status=%s code=%s runtime=%s error=%+v result=%+v logs=%q", out.Status, out.ResolvedCode, out.Runtime, out.Error, out.Result, out.Logs)
}

// tarOfFiles packs files, in order, as they are: no check of what a bundle
// must hold.
func tarOfFiles(t *testing.T, files ...[2]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, f := range files {
		if err := tw.WriteHeader(&tar.Header{Name: f[0], Mode: 0o644, Size: int64(len(f[1])), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(f[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// Whatever a bundle holds, its invocations end the same whether the runner
// keeps it open or reads it every time, and the same the first time and the
// times after: a bundle or a manifest that is wrong fails as it always did.
func TestABundleEndsTheSameOpenOrRead(t *testing.T) {
	manifestJSON := func(change func(*domain.Manifest)) string {
		m := baseManifest()
		if change != nil {
			change(&m)
		}
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	js := manifestJSON(nil)
	wasm := manifestJSON(func(m *domain.Manifest) { m.Runtime, m.Entry = domain.RuntimeCSWASM, "module.wasm" })
	python := manifestJSON(func(m *domain.Manifest) { m.Runtime, m.Entry = domain.RuntimeCSPython, "function.py" })
	answer := `export default function () { return { statusCode: 200, body: "ran" } }`
	whole := tarOfFiles(t, [2]string{"function.js", answer}, [2]string{"manifest.json", js})
	cases := []struct {
		name   string
		bundle []byte
		// status, errType and code are what the invocation ends with, and
		// runtime the runtime it names.
		status, errType string
		code            cserrors.Code
		runtime         string
		// message is in the message of the error.
		message string
	}{
		{name: "a function", bundle: whole, status: "success", runtime: domain.RuntimeCSJS},
		{name: "not a tar", bundle: []byte("not-a-tar"), status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "EOF"},
		{name: "no bytes", bundle: nil, status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing manifest.json"},
		{name: "cut short", bundle: whole[:len(whole)/2], status: "error", errType: "BundleError", code: cserrors.CSValidationManifest},
		{
			name: "no manifest", bundle: tarOfFiles(t, [2]string{"function.js", answer}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing manifest.json",
		},
		{
			name: "no function.js", bundle: tarOfFiles(t, [2]string{"manifest.json", js}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing function.js",
		},
		{
			name: "a path out of the bundle", bundle: tarOfFiles(t, [2]string{"function.js", answer}, [2]string{"manifest.json", js}, [2]string{"../evil", "x"}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: `invalid file path "../evil"`,
		},
		{
			name: "a manifest that is not JSON", bundle: tarOfFiles(t, [2]string{"function.js", answer}, [2]string{"manifest.json", "{"}),
			status: "error", errType: "ManifestError", code: cserrors.CSValidationManifest,
		},
		{
			name:   "a manifest of another schema",
			bundle: tarOfFiles(t, [2]string{"function.js", answer}, [2]string{"manifest.json", manifestJSON(func(m *domain.Manifest) { m.Schema = "v0" })}),
			status: "error", errType: "ManifestError", code: cserrors.CSValidationManifest, message: "unsupported schema",
		},
		{
			name:   "an import map that is not JSON",
			bundle: tarOfFiles(t, [2]string{"function.js", answer}, [2]string{"import-map.json", "{"}, [2]string{"manifest.json", js}),
			status: "error", errType: "ImportMapError", code: cserrors.CSValidationManifest, runtime: domain.RuntimeCSJS, message: "decode import-map.json",
		},
		{
			name:   "an import map of another schema",
			bundle: tarOfFiles(t, [2]string{"function.js", answer}, [2]string{"import-map.json", `{"schema":"v0"}`}, [2]string{"manifest.json", js}),
			status: "error", errType: "ImportMapError", code: cserrors.CSValidationManifest, runtime: domain.RuntimeCSJS, message: "unsupported import-map schema",
		},
		{
			name:   "a function that does not compile",
			bundle: tarOfFiles(t, [2]string{"function.js", "export default function ( {"}, [2]string{"manifest.json", js}),
			status: "error", errType: ErrorTypeException, code: cserrors.CSRuntimeException, runtime: domain.RuntimeCSJS, message: "SyntaxError",
		},
		{
			name:   "a runtime this runner has no adapter for",
			bundle: tarOfFiles(t, [2]string{"manifest.json", wasm}, [2]string{"module.wasm", "\x00asm"}),
			status: "error", errType: "RuntimeUnsupported", code: cserrors.CSRuntimeUnsupported, runtime: domain.RuntimeCSWASM, message: "runtime not installed in this binary: cs-wasm",
		},
		{
			name:   "a runtime whose adapter the runner has",
			bundle: tarOfFiles(t, [2]string{"function.py", "x"}, [2]string{"manifest.json", python}),
			status: "success", runtime: domain.RuntimeCSPython,
		},
		{
			name:   "a manifest of another runtime before that of cs-js",
			bundle: tarOfFiles(t, [2]string{"manifest.json", wasm}, [2]string{"function.js", answer}, [2]string{"manifest.json", js}),
			status: "success", runtime: domain.RuntimeCSJS,
		},
		{
			name:   "a manifest of cs-js before that of another runtime",
			bundle: tarOfFiles(t, [2]string{"manifest.json", js}, [2]string{"function.js", answer}, [2]string{"manifest.json", wasm}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing module.wasm",
		},
	}
	registry := func() *Registry {
		return NewRegistry(append(Placeholders(), &fakeExecutor{name: domain.RuntimeCSPython, body: "from-fake"})...)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reading := New(Wiring{Bundles: NewOpenBundles(0, 0)}, registry())
			keeping := New(Wiring{}, registry())
			run := func(r *Runner) ExecutionOutput {
				request := invocationReq("api", nil, time.Now().Add(5*time.Second))
				request.ActivationID, request.RequestID = "act-1", "req-1"
				return r.Execute(t.Context(), tc.bundle, request)
			}
			first := run(reading)
			if first.Status != tc.status || first.ResolvedCode != tc.code || first.Runtime != tc.runtime {
				t.Fatalf("the invocation ended with %s", outcomeOf(first))
			}
			if tc.errType == "" {
				if first.Error != nil {
					t.Fatalf("the invocation failed with %+v", first.Error)
				}
			} else if first.Error == nil || first.Error.Type != tc.errType || !strings.Contains(first.Error.Message, tc.message) {
				t.Fatalf("the invocation failed with %+v, want %s with %q", first.Error, tc.errType, tc.message)
			}
			for i := range 3 {
				if got := run(keeping); outcomeOf(got) != outcomeOf(first) {
					t.Fatalf("invocation %d of the bundle kept open ended with\n%s\nand one that reads it every time with\n%s", i, outcomeOf(got), outcomeOf(first))
				}
			}
			if stats := keeping.bundles.Stats(); len(tc.bundle) > 0 && (stats.Opens != 1 || stats.Reads != 1) {
				t.Fatalf("three invocations left the open bundles at %+v", stats)
			}
		})
	}
}

// Of a function of another runtime the cs-js runner reads the manifest alone,
// once: the files are for the runtime the function goes to.
func TestTheManifestOfAnotherRuntimeIsReadOnce(t *testing.T) {
	manifest := baseManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSWASM, "module.wasm"
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	module := strings.Repeat("m", 1<<20)
	raw := tarOfFiles(t, [2]string{"manifest.json", string(manifestRaw)}, [2]string{"module.wasm", module})
	opened := NewOpenBundles(DefaultOpenBundles, DefaultOpenBundleBytes)
	adapter := &fakeExecutor{name: domain.RuntimeCSWASM, body: "from-wasm"}
	runner := New(Wiring{Bundles: opened}, NewRegistry(append(Placeholders(), adapter)...))
	for i := range 3 {
		out := runner.Execute(t.Context(), raw, invocationReq("api", nil, time.Now().Add(5*time.Second)))
		if out.Status != "success" || out.Result.Body != "from-wasm" || out.Runtime != domain.RuntimeCSWASM {
			t.Fatalf("run %d ended with %s", i, outcomeOf(out))
		}
	}
	stats := opened.Stats()
	if stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != 2 || stats.Reads != 1 || stats.Digests != 0 {
		t.Fatalf("after three invocations the open bundles are %+v", stats)
	}
	// The bundle itself, and next to nothing read from it.
	if extra := stats.Bytes - int64(len(raw)); extra < 0 || extra > int64(len(manifestRaw)) {
		t.Fatalf("the runner keeps %d bytes of a bundle of %d bytes whose function another runtime runs", stats.Bytes, len(raw))
	}
}

// Invocations that come at once find one open bundle, read once, and run
// apart on it.
func TestInvocationsAtOnceReadABundleOnce(t *testing.T) {
	opened := NewOpenBundles(DefaultOpenBundles, DefaultOpenBundleBytes)
	runner := New(Wiring{Bundles: opened}, nil)
	raw := statefulBundle(t)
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
	if stats := opened.Stats(); stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != 39 || stats.Reads != 1 || stats.Digests != 2 {
		t.Fatalf("after forty invocations at once the open bundles are %+v", stats)
	}
}

// The runner changes neither the bytes of the bundle it is given nor what it
// read from them, whatever the function does: the invocations that follow
// run on both.
func TestTheRunnerChangesNothingOfABundle(t *testing.T) {
	opened := NewOpenBundles(DefaultOpenBundles, DefaultOpenBundleBytes)
	runner := New(Wiring{Bundles: opened}, nil)
	raw := statefulBundle(t)
	before := bytes.Clone(raw)
	for n := 1; n <= 3; n++ {
		runFound(t, runner, raw, n)
	}
	if !bytes.Equal(raw, before) {
		t.Fatal("the runner changed the bytes of the bundle it was given")
	}
	fresh, err := bundle.ExtractTar(before)
	if err != nil {
		t.Fatal(err)
	}
	read := ReadBundle(opened.Open(raw), readJSBundle)
	if !maps.EqualFunc(read.files, fresh, bytes.Equal) {
		t.Fatal("the files the runner keeps of the bundle are not those of the bundle any more")
	}
	if want, err := domain.ParseManifest(fresh["manifest.json"]); err != nil || !reflect.DeepEqual(read.manifest, want) {
		t.Fatalf("the manifest the runner keeps is %+v, and the bundle's %+v (%v)", read.manifest, want, err)
	}
}

// An invocation of a bundle the runner keeps open does not copy the files of
// the bundle again: what it allocates is less than the bundle holds.
func TestAnInvocationDoesNotUnpackItsBundleAgain(t *testing.T) {
	const blob = 4 << 20
	manifestRaw, err := json.Marshal(baseManifest())
	if err != nil {
		t.Fatal(err)
	}
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{
		"function.js":   []byte(`export default function () { return { statusCode: 200, body: "ok" } }`),
		"data/blob.bin": bytes.Repeat([]byte{7}, blob),
		"manifest.json": manifestRaw,
	})
	if err != nil {
		t.Fatal(err)
	}
	runner := NewRunner(NewMemoryKV(), NopCodeQ{}, 0, 0, 0)
	run := func() {
		if out := runner.Execute(t.Context(), raw, invocationReq("api", nil, time.Now().Add(5*time.Second))); out.Status != "success" {
			t.Fatalf("the function ended with %s %+v", out.Status, out.Error)
		}
	}
	run()
	const invocations = 5
	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	for range invocations {
		run()
	}
	goruntime.ReadMemStats(&after)
	if each := (after.TotalAlloc - before.TotalAlloc) / invocations; each > blob/4 {
		t.Fatalf("an invocation of a bundle of %d bytes that ran before allocates %d bytes", len(raw), each)
	}
}
