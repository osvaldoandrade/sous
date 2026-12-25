//go:build unix

package worker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	goruntime "runtime"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

// testRuntimes are the runtimes of the test binary when a Pool starts it to
// run a function: those of cs-server.
func testRuntimes(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), python.New(w))...)
}

// A process builds its runtimes for its first invocation and runs the next
// ones on them: the runners, their registry and the transport they share.
func TestAProcessBuildsItsRuntimesOnce(t *testing.T) {
	var wirings []runtime.Wiring
	c := &child{assemble: func(w runtime.Wiring) *runtime.Registry {
		wirings = append(wirings, w)
		return testRuntimes(w)
	}}
	run := runMessage{MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20}
	first := c.runner(run)
	if second := c.runner(run); second != first {
		t.Fatal("the second invocation of a process built its runners again")
	}
	if len(wirings) != 1 {
		t.Fatalf("the runtimes of a process were assembled %d times for two invocations", len(wirings))
	}
	w := wirings[0]
	if w.HTTPClient == nil || w.MaxResultBytes != run.MaxResultBytes || w.MaxErrorBytes != run.MaxErrorBytes || w.MaxLogBytes != run.MaxLogBytes || !w.KeepPython {
		t.Fatalf("the runtimes were wired with %+v", w)
	}
	if _, ok := w.KV.(remoteKV); !ok {
		t.Fatalf("the keys of functions are kept by %T, not by the invoker", w.KV)
	}
	if _, ok := w.CodeQ.(remoteCodeQ); !ok {
		t.Fatalf("the messages of functions go to %T, not to the invoker", w.CodeQ)
	}
	if _, ok := w.Workflows.(remoteWorkflows); !ok {
		t.Fatalf("the calls of functions to Cadence go to %T, not to the invoker", w.Workflows)
	}

	// Settings no Pool sends build them anew rather than run on wrong ones.
	run.AllowPrivateHosts = true
	if c.runner(run) == first || len(wirings) != 2 || !wirings[1].AllowPrivateHosts {
		t.Fatalf("other settings ran on the runtimes of the first: %d assemblies", len(wirings))
	}
	if wirings[1].IsolatePython {
		t.Fatal("the runtimes isolate cs-python interpreters, which the pool did not ask for")
	}
	run.IsolatePython = true
	if c.runner(run); len(wirings) != 3 || !wirings[2].IsolatePython {
		t.Fatalf("the runtimes of a pool that isolates cs-python interpreters were wired with %+v", wirings[len(wirings)-1])
	}
}

// A pool that isolates cs-python interpreters has its processes run each in
// namespaces of its own: there the interpreter is the first process and an
// unprivileged user, and sees no other process.
func TestAFunctionsProcessIsolatesItsInterpreter(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("namespaces are Linux's")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	h := newHarness(t, func(c *Config) { c.IsolatePython = true })
	raw := pyBundle(t, 64, `
import os
def handler(event, ctx):
    others = [p for p in os.listdir("/proc") if p.isdigit() and int(p) != os.getpid()]
    return {"statusCode": 200, "headers": {}, "body": "%d %d %d" % (os.getpid(), os.getuid(), len(others))}
`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	skipWithoutIsolation(t, out)
	if out.Status != "success" || out.Result == nil || out.Result.Body != "1 1000 0" {
		t.Fatalf("the interpreter of a function's process = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}

// The requests of a kept process's next invocation go over the connections
// of the last one: the process keeps one transport for all its invocations.
func TestAKeptProcessReusesItsConnections(t *testing.T) {
	var (
		mu      sync.Mutex
		callers []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		callers = append(callers, r.RemoteAddr)
		mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()
	manifest := manifestFor(domain.RuntimeCSJS, 64)
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	manifestRaw, _ := json.Marshal(manifest)
	source := `export default function(event) { const r = cs.http.fetch(event.url); return { statusCode: 200, body: r.body } }`
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": manifestRaw})
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, func(c *Config) {
		c.Spare, c.Keep = 1, 2
		c.AllowPrivateHosts = true // the test server listens on loopback
	})
	for i := range 2 {
		job := named("acme/fn@1", jobFor("acme", raw, 64, 10*time.Second))
		job.Request.Event = map[string]any{"url": server.URL}
		if out := h.run(t.Context(), t, job); out.Status != "success" {
			t.Fatalf("run %d = %s %+v", i, out.Status, out.Error)
		}
	}
	if starts := h.starts(); len(starts) != 2 || starts[1] != StartKept {
		t.Fatalf("the two runs started as %v", starts)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(callers) != 2 || callers[0] != callers[1] {
		t.Fatalf("the two runs of a kept process called from %v, not over one connection", callers)
	}
}

// A process keeps the code of its function compiled in one cache, which all
// its runtimes share and which the next invocation finds as the last left
// it. Its size is what the pool says, or the default.
func TestAProcessKeepsItsCodeCompiledInOneCache(t *testing.T) {
	for _, tc := range []struct {
		sent, want int64
	}{{0, runtime.DefaultCodeCacheBytes}, {1 << 20, 1 << 20}} {
		var wirings []runtime.Wiring
		c := &child{assemble: func(w runtime.Wiring) *runtime.Registry {
			wirings = append(wirings, w)
			return testRuntimes(w)
		}}
		run := runMessage{CodeCacheBytes: tc.sent}
		c.runner(run)
		c.runner(run)
		if len(wirings) != 1 {
			t.Fatalf("the runtimes of a process were assembled %d times", len(wirings))
		}
		if wirings[0].Code == nil {
			t.Fatal("the runtimes of a process were assembled without a cache for their code")
		}
		if got := wirings[0].Code.Stats().MaxBytes; got != tc.want {
			t.Fatalf("with %d bytes sent, the process keeps %d bytes of code, want %d", tc.sent, got, tc.want)
		}
	}
}

// The pool sends its processes the quota of the scratch directory of their
// cs-python interpreters with every invocation, and a process builds its
// runtimes with it: with the default of the runtime when the pool names none.
func TestThePoolSendsTheQuotaOfThePythonScratch(t *testing.T) {
	for _, megabytes := range []int{0, 8} {
		run := (&Pool{cfg: Config{PythonScratchMB: megabytes}}).runMessage(Job{})
		if run.PythonScratchMB != megabytes {
			t.Fatalf("a pool with a python scratch of %d MB sent %d", megabytes, run.PythonScratchMB)
		}
		var wirings []runtime.Wiring
		c := &child{assemble: func(w runtime.Wiring) *runtime.Registry {
			wirings = append(wirings, w)
			return testRuntimes(w)
		}}
		c.runner(run)
		c.runner(run)
		if len(wirings) != 1 || wirings[0].PythonScratchMB != megabytes {
			t.Fatalf("with %d MB sent, the runtimes of the process were wired %d times, with %+v", megabytes, len(wirings), wirings)
		}
		// Another quota, which no pool sends to the same process, is not run
		// on the runtimes of the first.
		run.PythonScratchMB = 16
		if c.runner(run); len(wirings) != 2 || wirings[1].PythonScratchMB != 16 {
			t.Fatalf("another quota ran on the runtimes of the first: %d assemblies", len(wirings))
		}
	}
}

// The pool sends its processes the size of their code cache with every
// invocation, as it sends the other settings of their runtimes.
func TestThePoolSendsTheSizeOfTheCodeCache(t *testing.T) {
	p := &Pool{cfg: Config{CodeCacheBytes: 3 << 20}}
	if run := p.runMessage(Job{}); run.CodeCacheBytes != 3<<20 {
		t.Fatalf("the pool sent a code cache of %d bytes", run.CodeCacheBytes)
	}
}
