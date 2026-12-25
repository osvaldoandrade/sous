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

// Runner is the cs-wasm execution adapter. Each call to Execute
// instantiates the publisher's module afresh against the cs.* host module,
// calls the exported handler, and closes the instance again. The wazero
// runtime and the host module outlive invocations, and the module is
// compiled once and kept compiled for the next calls (see modules). The
// Runner itself is reusable across invocations and safe for concurrent use
// because no per-invocation state lives on it.
type Runner struct {
	kv                  rt.KVProvider
	codeq               rt.CodeQProvider
	httpClient          *http.Client
	maxResultBytes      int
	maxErrorBytes       int
	maxLogBytes         int
	allowPrivateIPCheck bool
	// invoker runs the functions that modules call. Nil runs none.
	invoker rt.FunctionInvoker
	// cadence records the heartbeats of the modules that run as Cadence
	// activities. Nil records none: a heartbeat then fails.
	cadence rt.CadenceProvider
	// workflows serves the calls of the modules to the workflow API of
	// Cadence.
	workflows rt.CadenceWorkflows
	// modules compiles the modules of functions once.
	modules *modules
	// bundles keeps open the bundles the runner was given.
	bundles *rt.OpenBundles
}

// NewRunner returns a Runner configured with the same provider
// surface as the cs-js runner. Passing nil for kv installs an
// in-memory provider; passing nil for codeq installs the no-op
// publisher; zero or negative size caps fall back to the cs-js
// defaults so cs-wasm and cs-js produce identical truncation
// behaviour for parity fixtures.
func NewRunner(kv rt.KVProvider, codeq rt.CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	return New(rt.Wiring{KV: kv, CodeQ: codeq, MaxResultBytes: maxResultBytes, MaxErrorBytes: maxErrorBytes, MaxLogBytes: maxLogBytes})
}

// New returns the cs-wasm runtime wired as w says, as the cs-js runtime of
// the same Wiring is (runtime.New).
func New(w rt.Wiring) *Runner {
	w = w.WithDefaults()
	r := &Runner{
		kv:                  w.KV,
		codeq:               w.CodeQ,
		httpClient:          w.HTTPClient,
		maxResultBytes:      w.MaxResultBytes,
		maxErrorBytes:       w.MaxErrorBytes,
		maxLogBytes:         w.MaxLogBytes,
		allowPrivateIPCheck: !w.AllowPrivateHosts,
		invoker:             w.Invoker,
		cadence:             w.Cadence,
		workflows:           w.Workflows,
		modules:             newModules(w.Code),
		bundles:             w.Bundles,
	}
	if r.httpClient == nil {
		r.httpClient = egress.NewHTTPClient(func() bool { return r.allowPrivateIPCheck })
	}
	return r
}

// Execute runs the wasm module shipped in bundleBytes. The signature
// matches the cs-js runner.Execute contract so cs-invoker-pool and
// the local CLI can route between adapters without conditional code
// in the call site. The output ExecutionOutput is the type defined
// by the runtime package and shared across every adapter.
func (r *Runner) Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) rt.ExecutionOutput {
	start := time.Now()
	// The manifest and the module are read once for these bytes, at their
	// first invocation (see rt.OpenBundles).
	read := rt.ReadBundle(r.bundles.Open(bundleBytes), readBundle)
	if read.failure != nil {
		return read.failure.Outcome(start)
	}
	manifest, moduleBytes := read.manifest, read.module

	deadline := time.UnixMilli(request.DeadlineMS)
	if deadline.IsZero() || deadline.Before(time.Now()) {
		deadline = time.Now().Add(time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond)
	}
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	host := rt.NewHost(ctx, r.services(), manifest.Capabilities, request)
	bridge := &hostBridge{host: host}
	// What the module asks of the platform is bounded by runCtx.
	bridge.SetContext(runCtx)

	// The memory of the module is limited exactly, by what it is given to
	// grow into. The guard of the process, when there is one, covers what
	// the runtime itself needs on top of it to compile and run the module.
	memoryMB := rt.MemoryLimitMB(ctx, manifest)
	memory := newMemoryLimiter(memoryMB)
	rt.ArmMemoryGuard(ctx, int64(memoryMB)<<20+runtimeOverheadBytes)

	res, execErr := r.runWasm(runCtx, moduleBytes, request, bridge, memory)

	out := rt.ExecutionOutput{Status: "error"}
	out.Logs, out.Truncated = host.Logs()
	if execErr != nil {
		failure := classify(ctx, runCtx, execErr, memory, memoryMB)
		out.SetFailure(failure, host.Redact(failure.Error()), r.maxErrorBytes)
	} else {
		out.SetResult(res, r.maxResultBytes)
	}
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// services are what the hosts of the runner serve the calls of modules
// from.
func (r *Runner) services() rt.Services {
	return rt.Services{
		KV:          r.kv,
		CodeQ:       r.codeq,
		Cadence:     r.cadence,
		Workflows:   r.workflows,
		HTTP:        r.httpClient,
		DenyPrivate: r.allowPrivateIPCheck,
		MaxLogBytes: r.maxLogBytes,
		Invoker:     r.invoker,
	}
}

// classify says how a module that failed with err is reported. runCtx is
// the context it ran under.
func classify(ctx, runCtx context.Context, err error, memory *memoryLimiter, memoryMB int) *rt.Error {
	// A module that failed on purpose (cs_fail) fails with what it chose.
	var chosen *guestFailure
	if errors.As(err, &chosen) {
		return rt.Classify(runCtx, chosen.err)
	}
	// wazero recovers a host function that panicked into an error that
	// carries the Go stack, which is not for the caller.
	var goPanic goruntime.Error
	if errors.As(err, &goPanic) {
		err = rt.Recovered(ctx, goPanic)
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

// Name implements the runtime.Handler interface: the Runner is the
// Executor a runtime.Registry holds for cs-wasm.
func (r *Runner) Name() string { return domain.RuntimeCSWASM }

// The Runner is what a runtime.Registry holds for cs-wasm.
var _ rt.Executor = (*Runner)(nil)

// SetAllowPrivateIPCheck turns the check against private addresses on or
// off, as the cs-js runner's method of the same name does. Tests that serve
// on loopback turn it off.
func (r *Runner) SetAllowPrivateIPCheck(enabled bool) { r.allowPrivateIPCheck = enabled }
