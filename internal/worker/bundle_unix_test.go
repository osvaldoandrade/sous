//go:build unix

package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// runIn runs one invocation in c as the loop of a process does, and returns
// the outcome it would send.
func runIn(c *child, run runMessage, raw []byte) runtime.ExecutionOutput {
	next := c.take(run, raw)
	out := c.execute(next.ctx, next.run, next.bundle)
	c.guard.disarm()
	next.stop(nil)
	c.guard.settle()
	return out
}

// A process keeps open the bundle it was sent, in one memo that all its
// runtimes share: the first invocation unpacks it, parses its manifest and
// hashes its code, and the next ones run on what it read.
func TestAProcessReadsItsBundleOnce(t *testing.T) {
	answer := []byte(`{"statusCode":200,"headers":{},"body":"ok"}`)
	cases := []struct {
		name string
		raw  func(t *testing.T) []byte
		// reads and digests are what three invocations cost, and hits the
		// times they found the bundle open.
		reads, digests, hits uint64
	}{
		{
			// The cs-js runner reads the bundle and hashes function.js.
			name: domain.RuntimeCSJS, reads: 1, digests: 1, hits: 2,
			raw: func(t *testing.T) []byte {
				return jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
			},
		},
		{
			// The cs-js runner reads the manifest and the cs-wasm one the
			// module, which it knows again by its bytes.
			name: domain.RuntimeCSWASM, reads: 2, digests: 0, hits: 5,
			raw: func(t *testing.T) []byte {
				return wasmBundle(t, 64, wasmmod.Module{Data: answer, Handle: wasmmod.Answer(0, uint32(len(answer)))}.Build())
			},
		},
		{
			// The cs-js runner reads the manifest and the cs-python one the
			// files, and hashes the bundle for the key of the interpreter it
			// keeps.
			name: domain.RuntimeCSPython, reads: 2, digests: 1, hits: 5,
			raw: func(t *testing.T) []byte {
				if _, err := exec.LookPath("python3"); err != nil {
					t.Skipf("python3 not on PATH: %v", err)
				}
				return pyBundle(t, 64, "def handler(event, ctx):\n    return {\"statusCode\": 200, \"headers\": {}, \"body\": \"ok\"}\n")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := tc.raw(t)
			c := keptChild(t)
			var wirings []runtime.Wiring
			c.assemble = func(w runtime.Wiring) *runtime.Registry {
				wirings = append(wirings, w)
				interpreters := python.New(w)
				t.Cleanup(interpreters.Close)
				return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), interpreters)...)
			}
			run := runMessage{
				Request:  jobFor("acme", raw, 64, time.Minute).Request,
				MemoryMB: 64, MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
			}
			for i := range 3 {
				if out := runIn(c, run, raw); out.Status != "success" || out.Result == nil || out.Result.Body != "ok" || out.Runtime != tc.name {
					t.Fatalf("invocation %d = %s %+v %+v on %s", i, out.Status, out.Result, out.Error, out.Runtime)
				}
			}
			if len(wirings) != 1 || wirings[0].Bundles == nil {
				t.Fatalf("the runtimes of the process were assembled %d times, without a memo of their bundles: %+v", len(wirings), wirings)
			}
			stats := wirings[0].Bundles.Stats()
			if stats.Bundles != 1 || stats.Opens != 1 || stats.Hits != tc.hits || stats.Reads != tc.reads || stats.Digests != tc.digests {
				t.Fatalf("after three invocations the process has %+v, want one bundle opened once, found %d times, read %d times and hashed %d times",
					stats, tc.hits, tc.reads, tc.digests)
			}
		})
	}
}

// openBundlesReporter stands for the cs-python runtime in a process that
// answers, for a function of that runtime, with what its open bundles count
// (reportsOpenBundles).
type openBundlesReporter struct{ opened *runtime.OpenBundles }

func (openBundlesReporter) Name() string { return domain.RuntimeCSPython }

func (r openBundlesReporter) Execute(context.Context, []byte, domain.InvocationRequest) runtime.ExecutionOutput {
	stats := r.opened.Stats()
	return runtime.ExecutionOutput{
		Status: "success",
		Result: &domain.FunctionResponse{StatusCode: 200, Body: fmt.Sprintf("bundles=%d opens=%d hits=%d reads=%d", stats.Bundles, stats.Opens, stats.Hits, stats.Reads)},
	}
}

// reportsOpenBundles are the runtimes of the test binary started as a
// function's process with testChild set to "bundles": those of testRuntimes,
// but for cs-python.
func reportsOpenBundles(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), openBundlesReporter{opened: w.Bundles})...)
}

// A kept process runs every invocation on the very bytes of the bundle it
// was sent once: it finds the bundle open, and reads it no more. The process
// says so itself, from the other side of the pipe.
func TestAKeptProcessRunsEveryInvocationOnTheSameBundle(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Command = misbehaving(t, "bundles")
		c.Spare, c.Keep = 1, 2
	})
	// The cs-js runner of the process opens the bundle and reads its
	// manifest, and hands the function to the runtime that reports.
	raw := pyBundle(t, 64, "def handler(event, ctx):\n    return {}\n")
	before := bytes.Clone(raw)
	for i := range 4 {
		out := h.run(t.Context(), t, named("acme/fn@1", jobFor("acme", raw, 64, 20*time.Second)))
		want := fmt.Sprintf("bundles=1 opens=1 hits=%d reads=1", i)
		if out.Status != "success" || out.Result == nil || out.Result.Body != want {
			t.Fatalf("invocation %d found %s %+v %+v, want %s", i, out.Status, out.Result, out.Error, want)
		}
	}
	if got := fmt.Sprint(h.starts()); got != "[spare kept kept kept]" {
		t.Fatalf("the invocations started as %s", got)
	}
	// The pool itself changes nothing of the bundle it is given.
	if !bytes.Equal(raw, before) {
		t.Fatal("the pool changed the bytes of the bundle of the job")
	}

	// Another process is sent the bundle again, and opens it for itself.
	out := h.run(t.Context(), t, named("acme/other@1", jobFor("acme", raw, 64, 20*time.Second)))
	if want := "bundles=1 opens=1 hits=0 reads=1"; out.Status != "success" || out.Result == nil || out.Result.Body != want {
		t.Fatalf("the first invocation of another process found %s %+v %+v, want %s", out.Status, out.Result, out.Error, want)
	}
}

// A kept process whose bundle is larger than what an invocation may be
// charged with of the garbage before it does not collect its garbage before
// every invocation either: it does not unpack the bundle again, so that
// nothing of it is allocated from one invocation to the next.
func TestAKeptProcessWithALargeBundleDoesNotCollectBeforeEveryInvocation(t *testing.T) {
	const memoryMB = 128
	// More than an invocation of 128 MB may be charged with.
	blob := bytes.Repeat([]byte{7}, int(uncollectedAllowance(memoryMB<<20))*3/2)
	manifest, err := json.Marshal(manifestFor(domain.RuntimeCSJS, memoryMB))
	if err != nil {
		t.Fatal(err)
	}
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{
		"function.js":   []byte(`export default function() { return { statusCode: 200, body: "ok" } }`),
		"data/blob.bin": blob,
		"manifest.json": manifest,
	})
	if err != nil {
		t.Fatal(err)
	}
	c := keptChild(t)
	run, _ := keptInvocation(t, 1<<10, memoryMB)
	if out := runIn(c, run, raw); out.Status != "success" {
		t.Fatalf("the function ended with %s %+v", out.Status, out.Error)
	}
	const invocations = 20
	before := forcedCollections()
	for range invocations {
		if err := c.serve(c.take(run, raw)); err != nil {
			t.Fatal(err)
		}
	}
	if forced := forcedCollections() - before; forced > 3 {
		t.Fatalf("%d invocations of a small function with a bundle of %d MB in a kept process made it collect its garbage %d times", invocations, len(raw)>>20, forced)
	}
}
