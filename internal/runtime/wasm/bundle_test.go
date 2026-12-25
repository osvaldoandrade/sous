package wasm

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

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

// The bundle of a module is unpacked and its manifest parsed by the first
// invocation alone: those that follow find the bundle open. The compiled
// module is still looked for in the code cache at every invocation, which so
// knows what is in use.
func TestTheBundleOfAModuleIsReadOnce(t *testing.T) {
	opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
	code := rt.NewCodeCache(rt.DefaultCodeCacheBytes)
	r := New(rt.Wiring{Code: code, Bundles: opened})
	echo := buildEchoModule(t)
	raw := buildWasmBundle(t, echo, defaultManifest())
	for i := range 3 {
		if body, out := runBody(t.Context(), r, raw); body != "echo-ok" {
			t.Fatalf("run %d answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
	want := rt.OpenBundlesStats{
		MaxBundles: rt.DefaultOpenBundles, MaxBytes: rt.DefaultOpenBundleBytes,
		// The bundle, and the module read from it.
		Bundles: 1, Bytes: int64(len(raw) + len(echo)),
		Opens: 1, Hits: 2, Reads: 1,
	}
	if stats := opened.Stats(); stats != want {
		t.Fatalf("after three invocations the open bundles are %+v, want %+v", stats, want)
	}
	if stats := code.Stats(); stats.Entries != 1 || stats.Misses != 1 || stats.Hits != 2 {
		t.Fatalf("after three invocations the code cache has %+v", stats)
	}

	// Another module is another bundle.
	if body, out := runBody(t.Context(), r, buildWasmBundle(t, statefulModule(t), defaultManifest())); body != "first" {
		t.Fatalf("another module answered %q: %s %+v", body, out.Status, out.Error)
	}
	if stats := opened.Stats(); stats.Bundles != 2 || stats.Opens != 2 || stats.Reads != 2 {
		t.Fatalf("after another module the open bundles are %+v", stats)
	}
}

// Run as the runtimes of a program run it, a module is read once by each
// runtime that reads it: the cs-js runner reads its manifest, and the
// cs-wasm one its module, from one open bundle.
func TestAProgramReadsTheBundleOfAModuleOnce(t *testing.T) {
	w := rt.Wiring{
		Code:    rt.NewCodeCache(rt.DefaultCodeCacheBytes),
		Bundles: rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes),
	}
	runner := rt.New(w, rt.NewRegistry(append(rt.Placeholders(), New(w))...))
	echo := buildEchoModule(t)
	raw := buildWasmBundle(t, echo, defaultManifest())
	for i := range 3 {
		out := runner.Execute(t.Context(), raw, invocation(5*time.Second))
		if out.Status != "success" || out.Result.Body != "echo-ok" || out.Runtime != domain.RuntimeCSWASM {
			t.Fatalf("run %d = %s %+v %+v", i, out.Status, out.Result, out.Error)
		}
	}
	stats := w.Bundles.Stats()
	if stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != 5 || stats.Reads != 2 || stats.Digests != 0 {
		t.Fatalf("after three invocations the open bundles are %+v", stats)
	}
	if stats.Bytes != int64(len(raw)+len(echo)) {
		t.Fatalf("the program keeps %d bytes of a bundle of %d with a module of %d", stats.Bytes, len(raw), len(echo))
	}
}

// A runner whose memo keeps nothing reads the bundle at every invocation, as
// every runner did.
func TestARunnerThatKeepsNoBundleOpenReadsItEveryTime(t *testing.T) {
	opened := rt.NewOpenBundles(0, 0)
	r := New(rt.Wiring{Bundles: opened})
	raw := buildWasmBundle(t, statefulModule(t), defaultManifest())
	for i := range 3 {
		if body, out := runBody(t.Context(), r, raw); body != "first" {
			t.Fatalf("run %d answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
	if stats := opened.Stats(); stats != (rt.OpenBundlesStats{Opens: 3, Reads: 3}) {
		t.Fatalf("after three invocations the open bundles are %+v", stats)
	}
}

// outcomeOf is what an invocation answered or failed with, but for how long
// it took.
func outcomeOf(out rt.ExecutionOutput) string {
	return fmt.Sprintf("status=%s code=%s error=%+v result=%+v logs=%q", out.Status, out.ResolvedCode, out.Error, out.Result, out.Logs)
}

// Whatever a bundle holds, its invocations end the same whether the runner
// keeps it open or reads it every time, and the same the first time and the
// times after: a bundle or a manifest that is wrong fails as it always did.
func TestABundleEndsTheSameOpenOrRead(t *testing.T) {
	manifestRaw, err := json.Marshal(defaultManifest())
	if err != nil {
		t.Fatal(err)
	}
	manifest, module := string(manifestRaw), string(buildEchoModule(t))
	whole := tarOfFiles(t, [2]string{"manifest.json", manifest}, [2]string{"module.wasm", module})
	jsManifest := defaultManifest()
	jsManifest.Runtime, jsManifest.Entry = domain.RuntimeCSJS, "function.js"
	jsRaw, err := json.Marshal(jsManifest)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name            string
		bundle          []byte
		status, errType string
		code            cserrors.Code
		// message is in the message of the error.
		message string
	}{
		{name: "a module", bundle: whole, status: "success"},
		{name: "not a tar", bundle: []byte("not-a-tar"), status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "EOF"},
		{name: "no bytes", bundle: nil, status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing module.wasm"},
		{name: "cut short", bundle: whole[:len(whole)/2], status: "error", errType: "BundleError", code: cserrors.CSValidationManifest},
		{
			name: "no module", bundle: tarOfFiles(t, [2]string{"manifest.json", manifest}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing module.wasm",
		},
		{
			name: "no manifest", bundle: tarOfFiles(t, [2]string{"module.wasm", module}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing manifest.json",
		},
		{
			name: "an empty module", bundle: tarOfFiles(t, [2]string{"manifest.json", manifest}, [2]string{"module.wasm", ""}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing module.wasm",
		},
		{
			name: "a manifest that is not JSON", bundle: tarOfFiles(t, [2]string{"manifest.json", "{"}, [2]string{"module.wasm", module}),
			status: "error", errType: "ManifestError", code: cserrors.CSValidationManifest,
		},
		{
			name:   "a manifest of another schema",
			bundle: tarOfFiles(t, [2]string{"manifest.json", strings.Replace(manifest, "cs.function.script.v1", "v0", 1)}, [2]string{"module.wasm", module}),
			status: "error", errType: "ManifestError", code: cserrors.CSValidationManifest, message: "unsupported schema",
		},
		{
			name: "a module that is not WebAssembly", bundle: tarOfFiles(t, [2]string{"manifest.json", manifest}, [2]string{"module.wasm", "not a module"}),
			status: "error", errType: rt.ErrorTypeException, code: cserrors.CSRuntimeException, message: "compile",
		},
		{
			// The runner runs the module of the bundle it is given, whatever
			// runtime the manifest names: the cs-js runner dispatches on it.
			name: "a manifest of another runtime", bundle: tarOfFiles(t, [2]string{"manifest.json", string(jsRaw)}, [2]string{"module.wasm", module}),
			status: "success",
		},
		{
			// A path that leaves the bundle is not this runner's to refuse:
			// it writes no file.
			name: "a path out of the bundle", bundle: tarOfFiles(t, [2]string{"manifest.json", manifest}, [2]string{"module.wasm", module}, [2]string{"../evil", "x"}),
			status: "success",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reading := New(rt.Wiring{Bundles: rt.NewOpenBundles(0, 0)})
			opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
			keeping := New(rt.Wiring{Bundles: opened})
			first := reading.Execute(t.Context(), tc.bundle, invocation(5*time.Second))
			if first.Status != tc.status || first.ResolvedCode != tc.code {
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
				if got := keeping.Execute(t.Context(), tc.bundle, invocation(5*time.Second)); outcomeOf(got) != outcomeOf(first) {
					t.Fatalf("invocation %d of the bundle kept open ended with\n%s\nand one that reads it every time with\n%s", i, outcomeOf(got), outcomeOf(first))
				}
			}
			if stats := opened.Stats(); len(tc.bundle) > 0 && (stats.Opens != 1 || stats.Reads != 1) {
				t.Fatalf("three invocations left the open bundles at %+v", stats)
			}
		})
	}
}

// Invocations that come at once find one open bundle, read once.
func TestInvocationsAtOnceReadABundleOnce(t *testing.T) {
	opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
	r := New(rt.Wiring{Bundles: opened})
	raw := buildWasmBundle(t, statefulModule(t), defaultManifest())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 5 {
				if body, out := runBody(t.Context(), r, raw); body != "first" {
					t.Errorf("a run answered %q: %s %+v", body, out.Status, out.Error)
					return
				}
			}
		})
	}
	wg.Wait()
	if stats := opened.Stats(); stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != 39 || stats.Reads != 1 {
		t.Fatalf("after forty invocations at once the open bundles are %+v", stats)
	}
}

// The runner changes neither the bytes of the bundle it is given nor what it
// read from them, whatever the module does to its own memory: the
// invocations that follow run on both.
func TestTheRunnerChangesNothingOfABundle(t *testing.T) {
	opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
	r := New(rt.Wiring{Bundles: opened})
	module := statefulModule(t) // writes to its memory
	raw := buildWasmBundle(t, module, defaultManifest())
	before := bytes.Clone(raw)
	for i := range 3 {
		if body, out := runBody(t.Context(), r, raw); body != "first" {
			t.Fatalf("run %d answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
	if !bytes.Equal(raw, before) {
		t.Fatal("the runner changed the bytes of the bundle it was given")
	}
	read := rt.ReadBundle(opened.Open(raw), readBundle)
	if read.failure != nil || !bytes.Equal(read.module, module) || !reflect.DeepEqual(read.manifest, defaultManifest()) {
		t.Fatalf("what the runner keeps of the bundle is not what the bundle holds any more: %+v", read.failure)
	}
}

// An invocation of a bundle the runner keeps open does not copy the files of
// the bundle again: what it allocates is less than the bundle holds.
func TestAnInvocationDoesNotUnpackItsBundleAgain(t *testing.T) {
	const blob = 4 << 20
	manifestRaw, err := json.Marshal(defaultManifest())
	if err != nil {
		t.Fatal(err)
	}
	raw := tarOfFiles(t,
		[2]string{"data/blob.bin", strings.Repeat("\x07", blob)},
		[2]string{"manifest.json", string(manifestRaw)},
		[2]string{"module.wasm", string(buildEchoModule(t))})
	r := NewRunner(nil, nil, 0, 0, 0)
	run := func() {
		if body, out := runBody(t.Context(), r, raw); body != "echo-ok" {
			t.Fatalf("the module answered %q: %s %+v", body, out.Status, out.Error)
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
