package invoker

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/invoke"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// testRuntimes are the runtimes of the tests, in the invoker and in the
// processes it starts: those of cs-server.
func testRuntimes(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), python.New(w))...)
}

// The runtimes the invoker is given are wired with its own store, its own
// publisher and its limits, in place of the placeholders that know only
// their names, and they run the functions of their runtime.
func TestTheInvokerWiresItsRuntimes(t *testing.T) {
	names := []string{domain.RuntimeCSWASM, domain.RuntimeCSPython}
	placeholders := runtime.NewRegistry(runtime.Placeholders()...)
	before := map[string]runtime.Handler{}
	for _, name := range names {
		h, ok := placeholders.Lookup(name)
		if !ok {
			t.Fatalf("runtime %s is not registered", name)
		}
		before[name] = h
	}

	cfg := config.Config{}
	cfg.CSInvokerPool.Limits.MaxResultBytes, cfg.CSInvokerPool.Limits.MaxErrorBytes, cfg.CSInvokerPool.Limits.MaxLogBytes = 1024, 1024, 1024
	cfg.CSInvokerPool.Limits.PythonScratchMB = 8
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wirings []runtime.Wiring
	var built *runtime.Registry
	deps := roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
		Runtimes: func(w runtime.Wiring) *runtime.Registry {
			wirings = append(wirings, w)
			built = testRuntimes(w)
			return built
		},
	}
	e, err := New(deps)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	if len(wirings) != 1 {
		t.Fatalf("the invoker assembled its runtimes %d times", len(wirings))
	}
	w := wirings[0]
	if w.KV != runtime.KVProvider(hostservices.NewKV(deps.Store)) {
		t.Fatalf("the runtimes keep the keys of functions in %T, not in the store", w.KV)
	}
	if _, ok := w.CodeQ.(hostservices.Publisher); !ok {
		t.Fatalf("the runtimes publish through %T, not through the invoker's publisher", w.CodeQ)
	}
	if w.MaxResultBytes != 1024 || w.MaxErrorBytes != 1024 || w.MaxLogBytes != 1024 || w.AllowPrivateHosts || w.PythonScratchMB != 8 {
		t.Fatalf("the runtimes were wired with %+v", w)
	}
	for _, name := range names {
		after, ok := built.Lookup(name)
		if !ok || after == before[name] {
			t.Fatalf("runtime %s still uses its placeholder", name)
		}
		if _, isExecutor := after.(runtime.Executor); !isExecutor {
			t.Fatalf("runtime %s is not executable after registration", name)
		}
	}

	req := isolationRequest("t_aaaaaa")
	req.DeadlineMS = time.Now().Add(5 * time.Second).UnixMilli()
	out := e.safeExecute(t.Context(), wasmFunction(t), req)
	if out.Status != "success" || out.Runtime != domain.RuntimeCSWASM {
		t.Fatalf("a cs-wasm function in the invoker = %s on %q (%+v)", out.Status, out.Runtime, out.Error)
	}
}

// The invoker runs each cs-python interpreter in namespaces of its own, as a
// configuration file does by default (what it says of that at start is
// TestWhatTheInvokerSaysOfThePythonIsolation). A Config built in code
// without a word on it, as tests build them, runs them as the user of the
// invoker.
func TestTheInvokerIsolatesPythonAsItsConfigurationSays(t *testing.T) {
	for python, want := range map[string]bool{
		config.PythonIsolationNamespaces: true,
		config.PythonIsolationNone:       false,
		"":                               false,
	} {
		var pool config.InvokerPool
		pool.Isolation.Python = python
		if isolate := isolatesPython(pool); isolate != want {
			t.Errorf("python isolation %q isolates %v, want %v", python, isolate, want)
		}
	}

	cfg := config.Config{}
	cfg.CSInvokerPool.Isolation.Python = config.PythonIsolationNamespaces
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wiring runtime.Wiring
	e, err := New(roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
		Runtimes: func(w runtime.Wiring) *runtime.Registry { wiring = w; return testRuntimes(w) },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if !wiring.IsolatePython {
		t.Fatalf("the runtimes of an invoker that isolates cs-python were wired with %+v", wiring)
	}
}

// The processes an invoker starts for functions hold the scratch directory of
// their cs-python interpreters to the quota of its configuration
// (cs_invoker_pool.limits.python_scratch_mb): a function there writes no file
// larger than it.
func TestTheInvokerGivesItsProcessesTheQuotaOfThePythonScratch(t *testing.T) {
	if !worker.Supported {
		t.Skip("this system runs no function in a process of its own")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	cfg := config.Config{}
	cfg.CSInvokerPool.Isolation.Mode = config.IsolationProcess
	cfg.CSInvokerPool.Isolation.Spare = 1
	cfg.CSInvokerPool.Limits.PythonScratchMB = 2
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	e, err := New(roles.Deps{
		Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
		Runtimes: testRuntimes,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	manifest := defaultInvokerManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSPython, "function.py"
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	// 4 MB to one file, with 2 MB of scratch and 64 MB of memory.
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": rawManifest, "function.py": []byte(`
import os, tempfile
def handler(event, ctx):
    path = os.path.join(tempfile.gettempdir(), "large")
    try:
        with open(path, "wb") as f:
            for _ in range(4):
                f.write(bytes(1 << 20))
        stopped = "nothing"
    except OSError as e:
        stopped = "errno %d" % e.errno
    return {"statusCode": 200, "headers": {}, "body": "%d %s" % (os.path.getsize(path), stopped)}
`)})
	if err != nil {
		t.Fatal(err)
	}
	req := isolationRequest("t_aaaaaa")
	req.DeadlineMS = time.Now().Add(20 * time.Second).UnixMilli()
	out, err := e.run(t.Context(), nil, raw, req, domain.Version{Config: domain.VersionConfig{TimeoutMS: 20000, MemoryMB: 64}}, nil, nil, nil)
	if err != nil || out.Status != "success" || out.Result == nil {
		t.Fatalf("a cs-python function in a process of the invoker = %s %+v, %v", out.Status, out.Error, err)
	}
	if want := fmt.Sprintf("%d errno %d", 2<<20, syscall.EFBIG); out.Result.Body != want {
		t.Fatalf("with python_scratch_mb: 2 the function answered %q, want %q", out.Result.Body, want)
	}
}

// wasmFunction is the bundle of a cs-wasm function that answers at once.
func wasmFunction(t *testing.T) []byte {
	t.Helper()
	manifest := defaultInvokerManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSWASM, "module.wasm"
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for name, data := range map[string][]byte{"manifest.json": rawManifest, "module.wasm": wasmmod.Module{Handle: wasmmod.ReturnEmpty}.Build()} {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
