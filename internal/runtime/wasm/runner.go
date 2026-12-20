package wasm

import (
	"context"
	"errors"
	"net/http"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// entryFile is the canonical name of the WebAssembly module inside a
// cs-wasm bundle. The bundle tar must contain manifest.json plus this
// file; everything else is ignored at execute time. The control plane
// rejects bundles whose manifest declares "cs-wasm" but ships any
// other entry name at publish time (see manifest validation).
const entryFile = "module.wasm"

// Runner is the cs-wasm execution adapter. Each call to Execute spins
// up a fresh wazero runtime, instantiates the publisher's module
// against the cs.* host module, calls the exported handler, and
// tears the runtime down again. The Runner itself is reusable across
// invocations and safe for concurrent use because no per-invocation
// state lives on it.
type Runner struct {
	kv                  rt.KVProvider
	codeq               rt.CodeQProvider
	httpClient          *http.Client
	maxResultBytes      int
	maxErrorBytes       int
	maxLogBytes         int
	allowPrivateIPCheck bool
}

// NewRunner returns a Runner configured with the same provider
// surface as the cs-js runner. Passing nil for kv installs an
// in-memory provider; passing nil for codeq installs the no-op
// publisher; zero or negative size caps fall back to the cs-js
// defaults so cs-wasm and cs-js produce identical truncation
// behaviour for parity fixtures.
func NewRunner(kv rt.KVProvider, codeq rt.CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	if kv == nil {
		kv = rt.NewMemoryKV()
	}
	if codeq == nil {
		codeq = rt.NopCodeQ{}
	}
	if maxResultBytes <= 0 {
		maxResultBytes = 256 * 1024
	}
	if maxErrorBytes <= 0 {
		maxErrorBytes = 64 * 1024
	}
	if maxLogBytes <= 0 {
		maxLogBytes = 1 << 20
	}
	r := &Runner{
		kv:                  kv,
		codeq:               codeq,
		maxResultBytes:      maxResultBytes,
		maxErrorBytes:       maxErrorBytes,
		maxLogBytes:         maxLogBytes,
		allowPrivateIPCheck: true,
	}
	r.httpClient = egress.NewHTTPClient(func() bool { return r.allowPrivateIPCheck })
	return r
}

// Execute runs the wasm module shipped in bundleBytes. The signature
// matches the cs-js runner.Execute contract so cs-invoker-pool and
// the local CLI can route between adapters without conditional code
// in the call site. The output ExecutionOutput is the type defined
// by the runtime package and shared across every adapter.
func (r *Runner) Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) rt.ExecutionOutput {
	start := time.Now()
	files, err := extractBundle(bundleBytes)
	if err != nil {
		return rt.Failed("BundleError", err.Error(), cserrors.CSValidationManifest, start)
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		return rt.Failed("ManifestError", err.Error(), cserrors.CSValidationManifest, start)
	}
	moduleBytes := files[entryFile]
	if len(moduleBytes) == 0 {
		return rt.Failed("BundleError", "bundle missing "+entryFile, cserrors.CSValidationManifest, start)
	}

	deadline := time.UnixMilli(request.DeadlineMS)
	if deadline.IsZero() || deadline.Before(time.Now()) {
		deadline = time.Now().Add(time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond)
	}
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	bridge := r.newBridge(ctx, runCtx, manifest, request)

	// The memory of the module is limited exactly, by what it is given to
	// grow into. The guard of the process, when there is one, covers what
	// the runtime itself needs on top of it to compile and run the module.
	memoryMB := rt.MemoryLimitMB(ctx, manifest)
	memory := newMemoryLimiter(memoryMB)
	rt.ArmMemoryGuard(ctx, int64(memoryMB)<<20+runtimeOverheadBytes)

	res, execErr := r.runWasm(runCtx, moduleBytes, request, bridge, memory)

	out := rt.ExecutionOutput{Status: "error"}
	out.Logs, out.Truncated = bridge.logger.snapshot()
	if execErr != nil {
		failure := classify(ctx, runCtx, execErr, memory, memoryMB)
		out.SetFailure(failure, failure.Error(), r.maxErrorBytes)
	} else {
		out.SetResult(res, r.maxResultBytes)
	}
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// newBridge is the state of one invocation that the host functions share.
// What the module asks of the platform is bounded by runCtx; what it logs
// also goes to the sink on ctx.
func (r *Runner) newBridge(ctx, runCtx context.Context, manifest domain.Manifest, request domain.InvocationRequest) *hostBridge {
	bridge := &hostBridge{
		caps:      manifest.Capabilities,
		tenant:    request.Tenant,
		kv:        rt.ScopeKV(r.kv, request.Tenant),
		codeq:     r.codeq,
		http:      r.httpClient,
		denyLocal: r.allowPrivateIPCheck,
		logger:    newLogBuffer(r.maxLogBytes),
	}
	bridge.logger.sink = rt.LogSink(ctx)
	bridge.SetContext(runCtx)
	return bridge
}

// classify says how a module that failed with err is reported. runCtx is
// the context it ran under.
func classify(ctx, runCtx context.Context, err error, memory *memoryLimiter, memoryMB int) *rt.Error {
	// wazero recovers a host function that panicked into an error that
	// carries the Go stack, which is not for the caller.
	var goPanic goruntime.Error
	if errors.As(err, &goPanic) {
		err = rt.RuntimePanic(ctx, goPanic)
	}
	// wazero ends a module at the deadline with an exit error that is the
	// context's: see Classify.
	failure := rt.Classify(runCtx, err)
	// The module asked for more memory than it may have, and then trapped,
	// as allocators do when they are refused. One that took the refusal and
	// failed for another reason, such as a call the host refused, failed for
	// that reason.
	if memory.exceeded.Load() && failure.Status() != "timeout" && (errors.Is(err, errMemoryLimit) || strings.Contains(err.Error(), "wasm error:")) {
		failure = &rt.Error{Code: cserrors.CSRuntimeMemory, Type: rt.ErrorTypeMemoryLimit, Err: errors.New(rt.MemoryLimitMessage(memoryMB))}
	}
	return failure
}

// Name implements the runtime.Handler interface so the package can
// register a stable runtime identifier with runtime.DefaultRegistry.
func (r *Runner) Name() string { return domain.RuntimeCSWASM }

// init registers a singleton Runner with the process-wide registry so
// the control plane recognises the cs-wasm runtime at publish time.
// The default instance uses in-memory providers; cs-invoker-pool
// replaces it on boot with the wired-up kv/codeq pair via Register().
func init() {
	rt.DefaultRegistry.Register(NewRunner(nil, nil, 0, 0, 0))
}

// Compile-time sanity check: Runner must satisfy runtime.Handler so
// it can register with the DefaultRegistry.
var _ rt.Handler = (*Runner)(nil)

// SetAllowPrivateIPCheck turns the check against private addresses on or
// off, as the cs-js runner's method of the same name does. Tests that serve
// on loopback turn it off.
func (r *Runner) SetAllowPrivateIPCheck(enabled bool) { r.allowPrivateIPCheck = enabled }
