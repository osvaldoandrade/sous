package python

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"reflect"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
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

// The bundle of a function is unpacked and its manifest parsed by the first
// invocation alone, and hashed once for the key of the interpreter a runner
// keeps: the invocations that follow find the bundle open. A runner that
// keeps no interpreter has no use for the digest.
func TestTheBundleOfAFunctionIsReadOnce(t *testing.T) {
	skipIfNoPython3(t)
	for _, tc := range []struct {
		name    string
		keep    bool
		digests uint64
		// runs are what the three invocations count.
		runs []int
	}{
		{"a runner that keeps its interpreter", true, 1, []int{1, 2, 3}},
		{"a runner that starts one each time", false, 0, []int{1, 1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
			r := New(rt.Wiring{IsolatePython: isolation() == nil, KeepPython: tc.keep, Bundles: opened})
			t.Cleanup(r.Close)
			raw := buildPyBundle(t, defaultManifest(), counting)
			for n, want := range tc.runs {
				if got := runs(t, r.Execute(t.Context(), raw, invocationOf(n+1, "", 10*time.Second))); got != want {
					t.Fatalf("invocation %d counted %d, want %d", n+1, got, want)
				}
			}
			want := rt.OpenBundlesStats{
				MaxBundles: rt.DefaultOpenBundles, MaxBytes: rt.DefaultOpenBundleBytes,
				Bundles: 1, Bytes: int64(len(raw)) + filesBytes(t, raw),
				Opens: 1, Hits: 2, Reads: 1, Digests: tc.digests,
			}
			if stats := opened.Stats(); stats != want {
				t.Fatalf("after three invocations the open bundles are %+v, want %+v", stats, want)
			}
		})
	}
}

// Run as the runtimes of a function's process run it, a function is read once
// by each runtime that reads it: the cs-js runner reads its manifest, and the
// cs-python one its files, from one open bundle.
func TestAProgramReadsTheBundleOfAFunctionOnce(t *testing.T) {
	skipIfNoPython3(t)
	w := rt.Wiring{IsolatePython: isolation() == nil, KeepPython: true, Bundles: rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)}
	python := New(w)
	t.Cleanup(python.Close)
	runner := rt.New(w, rt.NewRegistry(append(rt.Placeholders(), python)...))
	raw := buildPyBundle(t, defaultManifest(), counting)
	for n := 1; n <= 3; n++ {
		out := runner.Execute(t.Context(), raw, invocationOf(n, "", 10*time.Second))
		if got := runs(t, out); got != n || out.Runtime != domain.RuntimeCSPython {
			t.Fatalf("invocation %d counted %d on %s", n, got, out.Runtime)
		}
	}
	stats := w.Bundles.Stats()
	if stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != 5 || stats.Reads != 2 || stats.Digests != 1 {
		t.Fatalf("after three invocations the open bundles are %+v", stats)
	}
}

// A runner whose memo keeps nothing reads and hashes the bundle at every
// invocation, as every runner did, and keeps its interpreter all the same.
func TestARunnerThatKeepsNoBundleOpenReadsItEveryTime(t *testing.T) {
	skipIfNoPython3(t)
	opened := rt.NewOpenBundles(0, 0)
	r := New(rt.Wiring{IsolatePython: isolation() == nil, KeepPython: true, Bundles: opened})
	t.Cleanup(r.Close)
	raw := buildPyBundle(t, defaultManifest(), counting)
	for n := 1; n <= 3; n++ {
		if got := runs(t, r.Execute(t.Context(), raw, invocationOf(n, "", 10*time.Second))); got != n {
			t.Fatalf("invocation %d counted %d", n, got)
		}
	}
	if stats := opened.Stats(); stats != (rt.OpenBundlesStats{Opens: 3, Reads: 3, Digests: 3}) {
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
	manifest := string(manifestRaw)
	answer := "def handler(event, ctx):\n    return {\"statusCode\": 200, \"body\": \"ran\"}\n"
	whole := tarOfFiles(t, [2]string{"function.py", answer}, [2]string{"manifest.json", manifest})
	jsManifest := defaultManifest()
	jsManifest.Runtime, jsManifest.Entry = domain.RuntimeCSJS, "function.js"
	jsRaw, err := json.Marshal(jsManifest)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		// python says the bundle gets as far as an interpreter.
		python          bool
		bundle          []byte
		status, errType string
		code            cserrors.Code
		// message is in the message of the error.
		message string
	}{
		{name: "a function", python: true, bundle: whole, status: "success"},
		{name: "not a tar", bundle: []byte("not-a-tar"), status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "EOF"},
		{name: "no bytes", bundle: nil, status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing manifest.json"},
		{name: "cut short", bundle: whole[:len(whole)/2], status: "error", errType: "BundleError", code: cserrors.CSValidationManifest},
		{
			name: "no function.py", bundle: tarOfFiles(t, [2]string{"manifest.json", manifest}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing function.py",
		},
		{
			name: "no manifest", bundle: tarOfFiles(t, [2]string{"function.py", answer}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing manifest.json",
		},
		{
			name: "an empty function.py", bundle: tarOfFiles(t, [2]string{"function.py", ""}, [2]string{"manifest.json", manifest}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing function.py",
		},
		{
			name: "a path out of the bundle", bundle: tarOfFiles(t, [2]string{"function.py", answer}, [2]string{"manifest.json", manifest}, [2]string{"../evil", "x"}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: `invalid file path "../evil"`,
		},
		{
			// A manifest that names no runtime that can be read is that of a
			// cs-js function, as far as the files of the bundle go.
			name: "a manifest that is not JSON", bundle: tarOfFiles(t, [2]string{"function.py", answer}, [2]string{"manifest.json", "{"}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing function.js",
		},
		{
			name: "a manifest that is not JSON beside a function.js", bundle: tarOfFiles(t, [2]string{"function.js", "x"}, [2]string{"function.py", answer}, [2]string{"manifest.json", "{"}),
			status: "error", errType: "ManifestError", code: cserrors.CSValidationManifest,
		},
		{
			name:   "a manifest of another schema",
			bundle: tarOfFiles(t, [2]string{"function.py", answer}, [2]string{"manifest.json", strings.Replace(manifest, "cs.function.script.v1", "v0", 1)}),
			status: "error", errType: "ManifestError", code: cserrors.CSValidationManifest, message: "unsupported schema",
		},
		{
			// The bundle of a cs-js function has no function.py to run.
			name: "the bundle of another runtime", bundle: tarOfFiles(t, [2]string{"function.js", "x"}, [2]string{"manifest.json", string(jsRaw)}),
			status: "error", errType: "BundleError", code: cserrors.CSValidationManifest, message: "bundle missing function.py",
		},
	}
	_, lookErr := exec.LookPath("python3")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.python && lookErr != nil {
				t.Skipf("python3 not on PATH: %v", lookErr)
			}
			for _, keep := range []bool{false, true} {
				reading := New(rt.Wiring{IsolatePython: isolation() == nil, KeepPython: keep, Bundles: rt.NewOpenBundles(0, 0)})
				opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
				keeping := New(rt.Wiring{IsolatePython: isolation() == nil, KeepPython: keep, Bundles: opened})
				t.Cleanup(reading.Close)
				t.Cleanup(keeping.Close)
				first := reading.Execute(t.Context(), tc.bundle, defaultInvocation(10*time.Second))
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
					if got := keeping.Execute(t.Context(), tc.bundle, defaultInvocation(10*time.Second)); outcomeOf(got) != outcomeOf(first) {
						t.Fatalf("invocation %d of the bundle kept open ended with\n%s\nand one that reads it every time with\n%s", i, outcomeOf(got), outcomeOf(first))
					}
				}
				if stats := opened.Stats(); len(tc.bundle) > 0 && (stats.Opens != 1 || stats.Reads != 1) {
					t.Fatalf("three invocations left the open bundles at %+v", stats)
				}
			}
		})
	}
}

// Invocations that come at once find one open bundle, read once, and each
// its own interpreter.
func TestInvocationsAtOnceReadABundleOnce(t *testing.T) {
	skipIfNoPython3(t)
	opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
	r := New(rt.Wiring{IsolatePython: isolation() == nil, Bundles: opened})
	raw := buildPyBundle(t, defaultManifest(), counting)
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := range 2 {
				out := r.Execute(t.Context(), raw, invocationOf(g*10+i, "", 20*time.Second))
				if out.Status != "success" {
					t.Errorf("an invocation ended with %s %+v", out.Status, out.Error)
					return
				}
			}
		})
	}
	wg.Wait()
	if stats := opened.Stats(); stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != 7 || stats.Reads != 1 || stats.Digests != 0 {
		t.Fatalf("after eight invocations at once the open bundles are %+v", stats)
	}
}

// The runner changes neither the bytes of the bundle it is given nor what it
// read from them, whatever the function does to the files of its scratch
// directory: the invocations that follow run on both.
func TestTheRunnerChangesNothingOfABundle(t *testing.T) {
	skipIfNoPython3(t)
	opened := rt.NewOpenBundles(rt.DefaultOpenBundles, rt.DefaultOpenBundleBytes)
	r := New(rt.Wiring{IsolatePython: isolation() == nil, Bundles: opened})
	// The function overwrites its own files where the interpreter runs.
	raw := buildPyBundle(t, defaultManifest(), `
import os
def handler(event, ctx):
    for name in ("function.py", "manifest.json"):
        try:
            with open(os.path.join(os.getcwd(), name), "w") as f:
                f.write("changed")
        except OSError:
            pass
    return {"statusCode": 200, "body": "ok"}
`)
	before := bytes.Clone(raw)
	for i := range 2 {
		if out := r.Execute(t.Context(), raw, defaultInvocation(10*time.Second)); out.Status != "success" || out.Result.Body != "ok" {
			t.Fatalf("run %d ended with %s %+v", i, out.Status, out.Error)
		}
	}
	if !bytes.Equal(raw, before) {
		t.Fatal("the runner changed the bytes of the bundle it was given")
	}
	fresh, err := bundle.ExtractTar(before)
	if err != nil {
		t.Fatal(err)
	}
	read := rt.ReadBundle(opened.Open(raw), readBundle)
	if read.failure != nil || !maps.EqualFunc(read.files, fresh, bytes.Equal) || !reflect.DeepEqual(read.manifest, defaultManifest()) {
		t.Fatalf("what the runner keeps of the bundle is not what the bundle holds any more: %+v", read.failure)
	}
}

// An invocation of a bundle the runner keeps open, on the interpreter it
// keeps, does not copy the files of the bundle again: what it allocates is
// less than the bundle holds.
func TestAnInvocationDoesNotUnpackItsBundleAgain(t *testing.T) {
	skipIfNoPython3(t)
	const blob = 4 << 20
	manifestRaw, err := json.Marshal(defaultManifest())
	if err != nil {
		t.Fatal(err)
	}
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{
		"function.py":   []byte("def handler(event, ctx):\n    return {\"statusCode\": 200, \"body\": \"ok\"}\n"),
		"data/blob.bin": bytes.Repeat([]byte{7}, blob),
		"manifest.json": manifestRaw,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := New(rt.Wiring{IsolatePython: isolation() == nil, KeepPython: true})
	t.Cleanup(r.Close)
	run := func() {
		if out := r.Execute(t.Context(), raw, defaultInvocation(time.Minute)); out.Status != "success" {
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
