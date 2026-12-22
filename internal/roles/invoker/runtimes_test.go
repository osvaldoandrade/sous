package invoker

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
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
	if kv, ok := w.KV.(runtimeKV); !ok || kv.store != deps.Store {
		t.Fatalf("the runtimes keep the keys of functions in %T, not in the store", w.KV)
	}
	if _, ok := w.CodeQ.(runtimePublisher); !ok {
		t.Fatalf("the runtimes publish through %T, not through the invoker's publisher", w.CodeQ)
	}
	if w.MaxResultBytes != 1024 || w.MaxErrorBytes != 1024 || w.MaxLogBytes != 1024 || w.AllowPrivateHosts {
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
// configuration file does by default, and warns when the file says none. A
// Config built in code without a word on it, as tests build them, runs them
// as the user of the invoker.
func TestTheInvokerIsolatesPythonAsItsConfigurationSays(t *testing.T) {
	for python, want := range map[string]struct {
		isolate bool
		warning string
	}{
		config.PythonIsolationNamespaces: {isolate: true},
		config.PythonIsolationNone:       {warning: "cs_invoker_pool.isolation.python is none"},
		"":                               {},
	} {
		var pool config.InvokerPool
		pool.Isolation.Python = python
		isolate, warning := pythonIsolation(pool)
		if isolate != want.isolate || (want.warning == "") != (warning == "") || !strings.Contains(warning, want.warning) {
			t.Errorf("python isolation %q = %v %q, want %v and a warning with %q", python, isolate, warning, want.isolate, want.warning)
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
