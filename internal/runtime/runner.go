package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// Runner is the cs-js runtime. It is reusable across invocations and safe
// for concurrent use: no state of an invocation lives on it.
type Runner struct {
	kv                  KVProvider
	codeq               CodeQProvider
	cadence             CadenceProvider
	httpClient          *http.Client
	maxResultBytes      int
	maxErrorBytes       int
	maxLogBytes         int
	allowPrivateIPCheck bool
	// invoker runs the functions that functions call. Nil runs none.
	invoker FunctionInvoker
	// runtimes holds the Executors of the other runtimes. Nil holds none.
	runtimes *Registry
	// programs compiles the code of functions once for its content.
	programs jsPrograms
}

// NewRunner returns a cs-js runtime that serves cs.kv from kv and cs.codeq
// from codeq, and cuts results, errors and logs to the given sizes. A nil
// provider is replaced by one in memory, or one that drops what it is given;
// a size of zero or less by its default. It runs cs-js functions alone: one
// of another runtime fails with CS_RUNTIME_UNSUPPORTED (see New).
func NewRunner(kv KVProvider, codeq CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	return New(Wiring{KV: kv, CodeQ: codeq, MaxResultBytes: maxResultBytes, MaxErrorBytes: maxErrorBytes, MaxLogBytes: maxLogBytes}, nil)
}

// New returns the cs-js runtime wired as w says. A function whose manifest
// names another runtime goes to the Executor that runtimes holds for it; a
// nil registry, or a slot without an Executor, fails such a function with
// CS_RUNTIME_UNSUPPORTED.
func New(w Wiring, runtimes *Registry) *Runner {
	w = w.WithDefaults()
	r := &Runner{
		kv:                  w.KV,
		codeq:               w.CodeQ,
		cadence:             w.Cadence,
		httpClient:          w.HTTPClient,
		maxResultBytes:      w.MaxResultBytes,
		maxErrorBytes:       w.MaxErrorBytes,
		maxLogBytes:         w.MaxLogBytes,
		allowPrivateIPCheck: !w.AllowPrivateHosts,
		invoker:             w.Invoker,
		runtimes:            runtimes,
		programs:            jsPrograms{cache: w.Code},
	}
	if r.httpClient == nil {
		r.httpClient = egress.NewHTTPClient(func() bool { return r.allowPrivateIPCheck })
	}
	return r
}

// SetAllowPrivateIPCheck toggles the runner-level private-IP guard.
// Tests that target a loopback HTTP server (httptest.NewServer binds
// 127.0.0.1) need to disable the guard so the call reaches the
// test server. Production code must leave it enabled — the private-IP
// block is a non-negotiable invariant from wiki/Operators-Security.md.
func (r *Runner) SetAllowPrivateIPCheck(enabled bool) {
	r.allowPrivateIPCheck = enabled
}

// jsFailure names the failures goja reports by their type: a stack overflow
// is a limit of the function, and an interrupt carries the Error it was given
// (ErrDeadlineExceeded or ErrCanceled), which nothing a function throws can
// pass for. A cancellation is reported without the line it stopped at.
func jsFailure(err error) error {
	var overflow *goja.StackOverflowError
	switch {
	case errors.As(err, &overflow):
		return &Error{Code: cserrors.CSRuntimeException, Type: ErrorTypeStackOverflow, Err: fmt.Errorf("the function nested more than %d calls", MaxCallStackSize)}
	case errors.Is(err, ErrCanceled):
		return ErrCanceled
	}
	return err
}

// jsCall is one invocation of a cs-js function: what its bundle holds, what
// it is called with, and the host that serves its calls.
type jsCall struct {
	manifest  domain.Manifest
	request   domain.InvocationRequest
	files     map[string][]byte
	importMap bundle.FrozenImportMap
	host      *Host
	// json makes the values of the function out of JSON.
	json *jsJSON
}

// services are what the hosts of the runner serve the calls of functions
// from.
func (r *Runner) services() Services {
	return Services{
		KV:          r.kv,
		CodeQ:       r.codeq,
		Cadence:     r.cadence,
		HTTP:        r.httpClient,
		DenyPrivate: r.allowPrivateIPCheck,
		MaxLogBytes: r.maxLogBytes,
		Invoker:     r.invoker,
	}
}

// Execute runs the function of bundleBytes for request and returns its
// outcome. The outcome names the runtime that ran it.
//
// Dispatch is on manifest.runtime. cs-js, also the implicit default of an
// empty runtime field, runs here. Any other runtime goes to the Executor the
// runner's registry holds for it, which the composition root of the program
// wired (see New). When the registry holds none, as for a runner of
// NewRunner, the outcome is an explicit CS_RUNTIME_UNSUPPORTED, so that the
// wrong runtime never runs the function silently.
func (r *Runner) Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) (out ExecutionOutput) {
	start := time.Now()
	// Whichever runtime runs the function, the outcome says where the time
	// went (see Timing).
	timing := &Timing{Started: start}
	ctx = timed(ctx, timing)
	defer func() {
		timing.Ran = time.Since(start)
		out.Timing = *timing
	}()
	// The bundle is checked whole, but the files of a function of another
	// runtime, which goes to that runtime as it is, are not read here.
	files, whole, err := bundle.ExtractForRuntime(bundleBytes, func(runtime string) bool { return !isCSJS(runtime) })
	if err != nil {
		return Failed("BundleError", err.Error(), cserrors.CSValidationManifest, start)
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		return Failed("ManifestError", err.Error(), cserrors.CSValidationManifest, start)
	}
	// Whichever runtime runs the function, the outcome says which it was.
	defer func() { out.Runtime = domain.NormalizeRuntime(manifest.Runtime) }()
	if adapter := r.selectRunner(manifest.Runtime); adapter != nil {
		return adapter.Execute(ctx, bundleBytes, request)
	}
	if !isCSJS(manifest.Runtime) {
		return Failed("RuntimeUnsupported", "runtime not installed in this binary: "+manifest.Runtime, cserrors.CSRuntimeUnsupported, start)
	}
	if !whole {
		// A bundle whose manifests named another runtime first.
		if files, err = bundle.ExtractTar(bundleBytes); err != nil {
			return Failed("BundleError", err.Error(), cserrors.CSValidationManifest, start)
		}
	}
	// E5.01: the frozen import map, if any, lets the runtime satisfy bare
	// specifiers locally. LoadImportMap returns an empty map when
	// import-map.json is absent — the v0.1 single-file path.
	importMap, err := bundle.LoadImportMap(files)
	if err != nil {
		return Failed("ImportMapError", err.Error(), cserrors.CSValidationManifest, start)
	}
	call := &jsCall{manifest: manifest, request: request, files: files, importMap: importMap}
	return r.executeJS(ctx, call, start)
}

// executeJS runs a cs-js function until its deadline and reports its outcome.
func (r *Runner) executeJS(ctx context.Context, call *jsCall, start time.Time) ExecutionOutput {
	deadline := time.UnixMilli(call.request.DeadlineMS)
	if deadline.IsZero() || deadline.Before(time.Now()) {
		deadline = time.Now().Add(time.Duration(call.manifest.Limits.TimeoutMS) * time.Millisecond)
	}
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	// The host takes the secrets out of what the function logs or fails
	// with before either is cut to its limit: a cut could leave part of a
	// secret behind, which nothing would recognize afterwards.
	call.host = NewHost(ctx, r.services(), call.manifest.Capabilities, call.request)

	res, execErr := r.runJS(runCtx, call)
	out := ExecutionOutput{Status: "error"}
	out.Logs, out.Truncated = call.host.Logs()
	if execErr != nil {
		// What goja reports is classified by its type and by what the host
		// functions threw, never by its text: see Classify.
		failure := Classify(runCtx, jsFailure(execErr))
		out.SetFailure(failure, call.host.Redact(failure.Error()), r.maxErrorBytes)
	} else {
		out.SetResult(res, r.maxResultBytes)
	}
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// runJS executes the publisher's function.js in a fresh goja isolate,
// interrupted at the deadline or when the caller goes away. The code it runs
// was compiled once for its content (see jsPrograms); the isolate, and all
// the state of the invocation, are its own.
//
// Nothing the function does ends the process or outlives the call: what
// its code throws where goja does not catch it, such as a getter of the
// result, fails the function; the error is read while the interrupt still
// holds (see settle); a panic of a host function or of the engine fails the
// invocation with ErrRuntimePanic; and an interrupt that reached Go code
// unwrapped is returned as the error it is.
func (r *Runner) runJS(ctx context.Context, call *jsCall) (res *domain.FunctionResponse, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			if interrupted, ok := rec.(*goja.InterruptedError); ok {
				res, err = nil, interrupted
				return
			}
			res, err = nil, Recovered(ctx, rec)
		}
	}()
	rt := goja.New()
	// A function that recurses without end stops here, with an error of its
	// own, instead of growing the stack of the process until it dies.
	rt.SetMaxCallStackSize(MaxCallStackSize)

	timeout := time.Until(time.UnixMilli(call.request.DeadlineMS))
	if timeout <= 0 {
		timeout = time.Duration(call.manifest.Limits.TimeoutMS) * time.Millisecond
	}
	timer := time.AfterFunc(timeout, func() {
		rt.Interrupt(ErrDeadlineExceeded)
	})
	defer timer.Stop()
	// Whoever waited for this invocation went away: the function stops too.
	stopOnCancel := context.AfterFunc(ctx, func() {
		if errors.Is(context.Cause(ctx), context.Canceled) {
			rt.Interrupt(ErrCanceled)
		}
	})
	defer stopOnCancel()
	defer rt.ClearInterrupt()

	if thrown := rt.Try(func() { res, err = r.callHandler(ctx, rt, call) }); thrown != nil {
		res, err = nil, thrown
	}
	if err != nil {
		return nil, settle(rt, err)
	}
	return res, nil
}

// callHandler sets up the cs.* surface and the imports of the bundle in rt,
// runs function.js and calls its default handler with the event and the
// ctx of the invocation.
func (r *Runner) callHandler(ctx context.Context, rt *goja.Runtime, call *jsCall) (*domain.FunctionResponse, error) {
	jsj, err := newJSJSON(rt)
	if err != nil {
		return nil, err
	}
	call.json = jsj
	if err := r.bindSurface(ctx, rt, call); err != nil {
		return nil, err
	}
	// The event and the ctx are objects of the function's own, whose keys
	// come in one order (jsJSON).
	event, err := jsj.value(call.request.Event)
	if err != nil {
		return nil, err
	}
	ctxDoc, err := jsj.value(ContextDoc(call.request))
	if err != nil {
		return nil, err
	}
	// From here on the memory the process takes is the function's: what
	// the platform built for it so far, the event among them, is not.
	ArmMemoryGuard(ctx, int64(MemoryLimitMB(ctx, call.manifest))<<20)
	handler, err := loadHandler(rt, r.programs.timed(timingOf(ctx)), call.files["function.js"], call.importMap, call.files)
	if err != nil {
		return nil, err
	}
	val, err := handler(goja.Undefined(), event, ctxDoc)
	if err != nil {
		return nil, err
	}
	resolved, err := r.awaitValue(ctx, rt, val)
	if err != nil {
		return nil, err
	}
	return toResponse(resolved)
}

// bindSurface installs the global cs, the calls of the invocation's host,
// CsError and the helpers of encoding, and an empty exports object.
func (r *Runner) bindSurface(ctx context.Context, rt *goja.Runtime, call *jsCall) error {
	csObj := rt.NewObject()
	h := call.host
	binds := []func() error{
		func() error { return bindErrors(rt, csObj) },
		func() error { return bindEncoding(rt) },
		func() error { return bindLog(rt, csObj, h) },
		func() error { return bindKV(ctx, rt, csObj, h, call.json) },
		func() error { return bindCodeQ(ctx, rt, csObj, h) },
		func() error { return bindHTTP(ctx, rt, csObj, h) },
		func() error { return bindCadence(ctx, rt, csObj, h) },
		func() error { return bindEnv(rt, csObj, h) },
		func() error { return bindInvoke(ctx, rt, csObj, h, call.json) },
		func() error { return rt.Set("cs", csObj) },
		func() error { return rt.Set("exports", rt.NewObject()) },
	}
	for _, bind := range binds {
		if err := bind(); err != nil {
			return err
		}
	}
	return nil
}

// selectRunner returns the Executor of the runner's registry for a non-cs-js
// runtime, or nil to indicate the caller should use the cs-js fast path. The
// cs-js runtime is the implicit default and lives on *Runner itself, so the
// registry is not asked for it: its entry is a slot, and returning *Runner
// here would recurse into Execute. A runtime whose entry is a slot, or that
// has none, also returns nil; the caller answers CS_RUNTIME_UNSUPPORTED.
func (r *Runner) selectRunner(runtime string) Executor {
	if isCSJS(runtime) {
		return nil
	}
	exec, ok := r.runtimes.Executor(runtime)
	if !ok {
		return nil
	}
	return exec
}

// isCSJS reports whether the runtime identifier means "the in-tree
// cs-js Goja path implemented on *Runner". Empty string is the v0.1
// implicit default and resolves to cs-js (manifests pre-dating the
// runtime discriminator round-trip unchanged).
func isCSJS(runtime string) bool {
	return runtime == "" || runtime == domain.RuntimeCSJS
}
