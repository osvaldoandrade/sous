package wasm

import (
	"context"
	"errors"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// hostBridge is the per-invocation state shared by every host function
// exported into the "env" module: the host of the invocation (rt.Host),
// which checks each call against the manifest, confines it to the tenant
// and keeps the log, the per-call deadline-bearing context, the guest's
// allocator and the last failure of a host call. The host functions only
// move bytes across the ABI and turn what the host answers into the status
// codes of the ABI.
//
// A fresh bridge is built for every Execute call and discarded when Execute
// returns. The host module is the runner's, compiled and instantiated once
// in a runtime that outlives invocations: every host function is a method
// of the bridge that reads nothing else of the invocation, and the host
// module finds the bridge of each call on the context of the call
// (withBridge), which only the invocation that made the bridge holds.
type hostBridge struct {
	host *rt.Host

	// ctx carries the per-call deadline. It is rebound on every entry
	// into the bridge from a wazero host function so user-controlled
	// host calls can be cancelled mid-flight along with the wasm
	// guest. See wireBridge for the rebinding contract.
	mu  sync.RWMutex
	ctx context.Context

	// allocFn is the guest-exported cs_alloc function. We can't look
	// it up until the guest is instantiated, so the bridge defers the
	// lookup to the moment the first host call needs to return a
	// payload to the guest.
	allocFn api.Function

	// last is the last failure of a host call, which cs_last_error
	// answers, and lastErr the error it is of, which cs_fail_last fails
	// with; nil while none failed.
	last    *lastFailure
	lastErr error
}

// hostName is the wasm module name the guest imports from. We always
// publish host calls under "env" because that's the convention WASI
// targets, AssemblyScript, and TinyGo all default to. Guests that
// want a different name can still bind explicitly with --import-name.
const hostName = "env"

// Canonical export names. Mirrors the cs-js surface so a tool authored
// against either runtime sees the same operations.
const (
	exportHTTPFetch    = "cs_http_fetch"
	exportKVGet        = "cs_kv_get"
	exportKVSet        = "cs_kv_set"
	exportKVDel        = "cs_kv_del"
	exportCodeQPublish = "cs_codeq_publish"
	exportLogWrite     = "cs_log_write"
)

// Imports are the host calls a module may import from the module env, by
// name: the names of the cs-wasm runtime in the host contract
// (spec/cs.host.v1.json).
func Imports() []string {
	return append([]string{exportLogWrite, exportKVGet, exportKVSet, exportKVDel, exportCodeQPublish, exportHTTPFetch}, statusImports()...)
}

// registerHostModule installs every cs_* host function under the
// "env" module in the wazero runtime. The host module holds no state of an
// invocation: each host function serves a call from the bridge of the
// invocation that made it (served), so that one host module serves every
// invocation of the runtime.
//
// The set of functions exposed here is exhaustive: the cs-wasm
// runtime is allowlist-first. WASI snapshot_preview1 imports are
// deliberately NOT registered — modules that need them will fail to
// instantiate, which is the documented "deny fs / proc / sock"
// invariant from wiki/Operators-Security.md.
func registerHostModule(ctx context.Context, runtime wazero.Runtime) error {
	builder := runtime.NewHostModuleBuilder(hostName)
	exportStatusImports(builder)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(served((*hostBridge).kvGet), []api.ValueType{
			api.ValueTypeI32, api.ValueTypeI32,
		}, []api.ValueType{api.ValueTypeI64}).
		WithParameterNames("key_ptr", "key_len").
		WithResultNames("packed_value").
		Export(exportKVGet)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(served((*hostBridge).kvSet), []api.ValueType{
			api.ValueTypeI32, api.ValueTypeI32,
			api.ValueTypeI32, api.ValueTypeI32,
			api.ValueTypeI32,
		}, []api.ValueType{api.ValueTypeI32}).
		WithParameterNames("key_ptr", "key_len", "val_ptr", "val_len", "ttl_seconds").
		WithResultNames("status").
		Export(exportKVSet)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(served((*hostBridge).kvDel), []api.ValueType{
			api.ValueTypeI32, api.ValueTypeI32,
		}, []api.ValueType{api.ValueTypeI32}).
		WithParameterNames("key_ptr", "key_len").
		WithResultNames("status").
		Export(exportKVDel)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(served((*hostBridge).codeqPublish), []api.ValueType{
			api.ValueTypeI32, api.ValueTypeI32,
			api.ValueTypeI32, api.ValueTypeI32,
		}, []api.ValueType{api.ValueTypeI32}).
		WithParameterNames("topic_ptr", "topic_len", "payload_ptr", "payload_len").
		WithResultNames("status").
		Export(exportCodeQPublish)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(served((*hostBridge).httpFetch), []api.ValueType{
			api.ValueTypeI32, api.ValueTypeI32,
		}, []api.ValueType{api.ValueTypeI64}).
		WithParameterNames("req_ptr", "req_len").
		WithResultNames("packed_response").
		Export(exportHTTPFetch)

	builder.NewFunctionBuilder().
		WithGoModuleFunction(served((*hostBridge).logWrite), []api.ValueType{
			api.ValueTypeI32,
			api.ValueTypeI32, api.ValueTypeI32,
		}, []api.ValueType{api.ValueTypeI32}).
		WithParameterNames("level", "msg_ptr", "msg_len").
		WithResultNames("status").
		Export(exportLogWrite)

	_, err := builder.Instantiate(ctx)
	return err
}

// bridgeKey is the key of the bridge of an invocation on the contexts of
// its calls into its module.
type bridgeKey struct{}

// withBridge returns ctx carrying b, for the calls of b's invocation into
// its module: the host functions serve what the module asks under ctx from
// b. A module cannot reach the context of its calls, so a call reaches the
// bridge of its own invocation and no other.
func withBridge(ctx context.Context, b *hostBridge) context.Context {
	return context.WithValue(ctx, bridgeKey{}, b)
}

// errNoInvocation is the failure of a host call made outside the calls of an
// invocation, which carry its bridge. The runner makes none.
var errNoInvocation = errors.New("cs-wasm: a host call outside the calls of an invocation")

// served is the host function of method: it serves each call from the
// bridge of the invocation the call belongs to, which wazero hands it on
// the context of the module's call (withBridge).
func served(method func(*hostBridge, context.Context, api.Module, []uint64)) api.GoModuleFunc {
	return func(ctx context.Context, mod api.Module, stack []uint64) {
		b, ok := ctx.Value(bridgeKey{}).(*hostBridge)
		if !ok {
			panic(errNoInvocation) // wazero returns it as the error of the call
		}
		method(b, ctx, mod, stack)
	}
}

// withCallContext rebinds the bridge's request context for the
// duration of a single host call. wazero passes a fresh ctx into
// every Go host function, but we want host operations (kv, http) to
// observe the per-call deadline carried by the bridge — wazero's
// own ctx is the runtime ctx, not the per-invocation one. The
// returned cleanup must run after the host body completes.
func (b *hostBridge) withCallContext(callCtx context.Context) context.Context {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ctx == nil {
		return callCtx
	}
	return mergeDeadlines(b.ctx, callCtx)
}

// mergeDeadlines returns a context derived from b whose deadline is
// the earlier of a.Deadline() and b.Deadline(). When a carries no
// deadline the original b is returned untouched. We accept the small
// cost of an unused cancel by routing it through context.AfterFunc
// on b — that way the merged context is finalised when either parent
// cancels and we don't leak the timer goroutine.
func mergeDeadlines(a, b context.Context) context.Context {
	da, aok := a.Deadline()
	if !aok {
		return b
	}
	db, bok := b.Deadline()
	if bok && !da.Before(db) {
		return b
	}
	ctx, cancel := context.WithDeadline(b, da)
	// Free the timer when a finishes early; the deadline goroutine
	// inside ctx already covers the deadline-elapsed case.
	context.AfterFunc(a, cancel)
	return ctx
}

// SetContext lets the runner pin the per-invocation context onto the
// bridge before user code runs. Wazero plumbs its own ctx through
// host calls; this lets every kv/http operation honour the same
// deadline the guest is bounded by.
func (b *hostBridge) SetContext(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ctx = ctx
}

// SetAlloc records the guest's cs_alloc export so output-bearing
// host calls (kvGet, httpFetch) can return payloads to the guest.
func (b *hostBridge) SetAlloc(fn api.Function) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.allocFn = fn
}

func (b *hostBridge) alloc() api.Function {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.allocFn
}

// status is a status code as a host function returns it to the guest.
func status(s int32) uint64 { return api.EncodeI32(s) }

// denied reports whether err is a refusal of the manifest or of the egress
// policy.
func denied(err error) bool {
	var coded *cserrors.CSError
	return errors.As(err, &coded) && statusOfCode(coded.Code) == StatusErrCapDenied
}
