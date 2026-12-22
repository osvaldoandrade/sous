package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

func TestRegistryRegisterLookup(t *testing.T) {
	r := NewRegistry()
	if r.Has("cs-js") {
		t.Fatal("fresh registry should not contain cs-js")
	}

	r.Register(SimpleHandler{N: "cs-js"})
	if !r.Has("cs-js") {
		t.Fatal("expected cs-js to be registered")
	}

	h, ok := r.Lookup("cs-js")
	if !ok || h == nil || h.Name() != "cs-js" {
		t.Fatalf("unexpected lookup result: %+v ok=%v", h, ok)
	}

	if _, ok := r.Lookup("cs-python"); ok {
		t.Fatal("cs-python should not be registered yet")
	}
}

func TestRegistryRegisterIgnoresNilAndEmpty(t *testing.T) {
	r := NewRegistry()
	r.Register(nil)
	r.Register(SimpleHandler{N: ""})
	if names := r.Names(); len(names) != 0 {
		t.Fatalf("registry should be empty, got %v", names)
	}
}

func TestRegistryNamesSorted(t *testing.T) {
	r := NewRegistry()
	r.Register(SimpleHandler{N: "cs-wasm"})
	r.Register(SimpleHandler{N: "cs-js"})
	r.Register(SimpleHandler{N: "cs-python"})

	got := r.Names()
	want := []string{"cs-js", "cs-python", "cs-wasm"}
	if len(got) != len(want) {
		t.Fatalf("Names = %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("Names[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestRegistryEnsureSupported(t *testing.T) {
	r := NewRegistry()
	r.Register(SimpleHandler{N: "cs-js"})

	if err := r.EnsureSupported("cs-js"); err != nil {
		t.Fatalf("cs-js should be supported: %v", err)
	}

	err := r.EnsureSupported("cs-unknown")
	if err == nil {
		t.Fatal("expected error for unknown runtime")
	}
	var csErr *cserrors.CSError
	if !errors.As(err, &csErr) {
		t.Fatalf("expected *cserrors.CSError, got %T", err)
	}
	if csErr.Code != cserrors.CSRuntimeUnsupported {
		t.Fatalf("code = %s, want %s", csErr.Code, cserrors.CSRuntimeUnsupported)
	}
	if got := httpx.StatusCode(csErr.Code); got != 400 {
		t.Fatalf("status = %d, want 400", got)
	}
}

func TestRegistryNilSafe(t *testing.T) {
	var r *Registry
	if r.Has("cs-js") {
		t.Fatal("nil registry should report Has=false")
	}
	if _, ok := r.Lookup("cs-js"); ok {
		t.Fatal("nil registry should report Lookup ok=false")
	}
	if names := r.Names(); names != nil {
		t.Fatalf("nil registry Names = %v, want nil", names)
	}
	// Register is a no-op on nil receiver.
	r.Register(SimpleHandler{N: "cs-js"})
}

// The slots of Placeholders hold every runtime the manifest accepts, and run
// none of them.
func TestPlaceholdersHaveCSJS(t *testing.T) {
	placeholders := NewRegistry(Placeholders()...)
	if !placeholders.Has(domain.RuntimeCSJS) {
		t.Fatal("the placeholders must include cs-js out of the box")
	}
	for _, name := range domain.SupportedManifestRuntimes {
		if !placeholders.Has(name) {
			t.Errorf("the placeholders lack %s", name)
		}
		if _, ok := placeholders.Executor(name); ok {
			t.Errorf("the placeholder of %s runs functions", name)
		}
	}
}

// TestRunnerDispatchesToRegisteredExecutor confirms the selectRunner
// helper inside Runner.Execute routes a non-cs-js bundle to the
// adapter registered for that runtime. We borrow the cs-python slot
// (the validator accepts the runtime name) and replace it with a
// fakeExecutor in the registry the runner is wired with, then assert
// the fake's Execute produced the response instead of the cs-js runJS
// path. This is the seam that lets internal/runtime/python and
// internal/runtime/wasm take over without cs-invoker-pool growing
// dispatch logic.
func TestRunnerDispatchesToRegisteredExecutor(t *testing.T) {
	runtimes := NewRegistry(Placeholders()...)
	runtimes.Register(&fakeExecutor{name: domain.RuntimeCSPython, body: "from-fake"})

	r := New(Wiring{}, runtimes)

	manifest := domain.Manifest{
		Schema:  "cs.function.script.v1",
		Runtime: domain.RuntimeCSPython,
		Entry:   "function.py",
		Handler: "default",
		Limits: domain.ManifestLimits{
			TimeoutMS:      3000,
			MemoryMB:       64,
			MaxConcurrency: 1,
		},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"ctr:"}, Ops: []string{"get"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1500},
		},
	}
	mraw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	tarBytes, _, _, err := bundle.BuildCanonical(map[string][]byte{
		"manifest.json": mraw,
		"function.py":   []byte("not real python; the fake adapter never reads this"),
	})
	if err != nil {
		t.Fatalf("BuildCanonical: %v", err)
	}

	out := r.Execute(context.Background(), tarBytes, domain.InvocationRequest{
		ActivationID: "act-1",
		Tenant:       "t_abc123",
		Namespace:    "payments",
		Ref:          domain.Ref{Function: "fn", Version: 1},
		Trigger:      domain.Trigger{Type: "api", Source: map[string]any{}},
		Principal:    domain.Principal{Sub: "user:1", Roles: []string{"role:app"}},
		DeadlineMS:   time.Now().Add(2 * time.Second).UnixMilli(),
		Event:        map[string]any{},
	})
	if out.Status != "success" {
		t.Fatalf("status = %q, want success; err=%+v", out.Status, out.Error)
	}
	if out.Result == nil || out.Result.Body != "from-fake" {
		t.Fatalf("dispatch did not reach fake executor: %+v", out.Result)
	}
}

// TestRunnerRejectsUnregisteredExecutor confirms that a manifest
// declaring a runtime the binary does not have an Executor for fails
// fast with CS_RUNTIME_UNSUPPORTED rather than silently running the
// cs-js path. We do this by registering a plain SimpleHandler (no
// Execute method) for a synthetic runtime name and asserting the
// invocation returns the typed error code.
func TestRunnerRejectsUnregisteredExecutor(t *testing.T) {
	// The cs-wasm slot of the placeholders is a SimpleHandler, so the
	// dispatch helper sees a Handler-without-Executor. We pick cs-wasm
	// because (a) Validate accepts it, and (b) a program that does not
	// wire the wasm adapter keeps that placeholder. We assert the
	// placeholder behaviour is preserved, for a runner wired with the
	// placeholders and for one wired with no registry at all.
	runtimes := NewRegistry(Placeholders()...)

	manifest := domain.Manifest{
		Schema:  "cs.function.script.v1",
		Runtime: domain.RuntimeCSWASM,
		Entry:   "module.wasm",
		Handler: "default",
		Limits: domain.ManifestLimits{
			TimeoutMS:      3000,
			MemoryMB:       64,
			MaxConcurrency: 1,
		},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"ctr:"}, Ops: []string{"get"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1500},
		},
	}
	mraw, _ := json.Marshal(manifest)
	tarBytes, _, _, err := bundle.BuildCanonical(map[string][]byte{
		"manifest.json": mraw,
		"module.wasm":   {0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00},
	})
	if err != nil {
		t.Fatalf("BuildCanonical: %v", err)
	}
	for name, r := range map[string]*Runner{"placeholders": New(Wiring{}, runtimes), "no registry": NewRunner(nil, nil, 0, 0, 0)} {
		out := r.Execute(context.Background(), tarBytes, domain.InvocationRequest{
			ActivationID: "act-1",
			Tenant:       "t_abc123",
			Namespace:    "payments",
			Ref:          domain.Ref{Function: "fn", Version: 1},
			Trigger:      domain.Trigger{Type: "api", Source: map[string]any{}},
			Principal:    domain.Principal{Sub: "user:1", Roles: []string{"role:app"}},
			DeadlineMS:   time.Now().Add(2 * time.Second).UnixMilli(),
			Event:        map[string]any{},
		})
		if out.Status != "error" {
			t.Fatalf("%s: status = %q, want error", name, out.Status)
		}
		if out.ResolvedCode != cserrors.CSRuntimeUnsupported {
			t.Fatalf("%s: resolved code = %q, want %q (err=%+v)", name, out.ResolvedCode, cserrors.CSRuntimeUnsupported, out.Error)
		}
	}
}

// fakeExecutor is a test double that satisfies Executor and returns
// a deterministic ExecutionOutput. Used by the dispatch tests above
// to assert Runner.Execute routes non-cs-js bundles to the registered
// adapter rather than running cs-js code.
type fakeExecutor struct {
	name string
	body string
}

func (f *fakeExecutor) Name() string { return f.name }

func (f *fakeExecutor) Execute(_ context.Context, _ []byte, _ domain.InvocationRequest) ExecutionOutput {
	body := f.body
	if body == "" {
		body = "ok"
	}
	return ExecutionOutput{
		Status: "success",
		Result: &domain.FunctionResponse{
			StatusCode: 200,
			Headers:    map[string]string{},
			Body:       body,
		},
	}
}
