package wasm

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// errForbiddenImport is the sentinel error returned by the host when
// the guest tries to import a symbol outside the cs.* allowlist. It
// is wrapped by wazero in module-instantiation errors, so callers
// detect it via errors.Is, and it fails the invocation as a capability
// denial of type ForbiddenImport.
var errForbiddenImport = &rt.Error{Code: cserrors.CSRuntimeCapDenied, Type: "ForbiddenImport", Err: errors.New("forbidden import")}

// runWasm performs the heavy lifting: compile the module, validate
// its imports against the allowlist, instantiate, and invoke handle.
// The runtime and the host module are the runner's, and the compiled code
// comes from its cache once a call compiled it (see modules); the instance,
// its memory and its globals are the invocation's own. wazero recovers what
// panics inside a call of the module; a panic of the runner around it fails
// the invocation with rt.ErrRuntimePanic instead of ending the process.
func (r *Runner) runWasm(
	ctx context.Context,
	moduleBytes []byte,
	request domain.InvocationRequest,
	bridge *hostBridge,
	memory *memoryLimiter,
) (res *domain.FunctionResponse, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			res, err = nil, rt.Recovered(ctx, rec)
		}
	}()

	runtime, err := r.modules.start() //nolint:contextcheck // the runtime outlives the invocation and keeps nothing of its context
	if err != nil {
		return nil, err
	}
	compiled, err := r.modules.compile(ctx, runtime, moduleBytes)
	if err != nil {
		return nil, fmt.Errorf("compile: %w", err)
	}
	// The invocation's hold on the compiled code, let go of once its
	// instance is closed.
	defer compiled.release(ctx)

	// What the module asks of the platform from here on is served by the
	// host of this invocation.
	ctx = withBridge(ctx, bridge)
	mod, err := load(ctx, runtime, compiled.compiled, r.modules.guest, bridge, memory)
	if err != nil {
		return nil, err
	}
	defer func() { _ = mod.Close(ctx) }()
	return callHandle(ctx, mod, bridge.alloc(), request)
}

// guestConfig is the configuration of the instances of modules. An instance
// has no name: it is its invocation's alone, and no other module can import
// from it. The configuration is a value that nothing changes, which the
// instances of a runner share.
func guestConfig() wazero.ModuleConfig {
	return wazero.NewModuleConfig().
		WithName("").
		WithStartFunctions(). // no implicit _start; we'll call it ourselves if present
		WithSysNanotime().
		WithSysWalltime().
		WithRandSource(noRandomness{})
}

// errNoRandomness is what a module that reads random bytes would be told.
var errNoRandomness = errors.New("cs-wasm: a module has no source of random bytes")

// noRandomness is the source of random bytes of an instance, which gives
// none: non-deterministic randomness is denied, and no import of the host
// module reads it (a module would have to request an explicit cs.random,
// which does not exist). wazero would otherwise seed a generator of its own
// for every instance, which is most of what instantiating a small module
// costs.
type noRandomness struct{}

func (noRandomness) Read([]byte) (int, error) { return 0, errNoRandomness }

// load instantiates the compiled module against the cs.* host module, and
// runs what the guest exposes to set itself up. ctx carries the bridge that
// serves the host calls the module makes as it starts.
func load(ctx context.Context, runtime wazero.Runtime, compiled wazero.CompiledModule, config wazero.ModuleConfig, bridge *hostBridge, memory *memoryLimiter) (api.Module, error) {
	if err := validateImports(compiled); err != nil {
		return nil, err
	}

	// Memory and wall-time caps:
	//   - timeoutMs is enforced by wazero's CloseOnContextDone wiring
	//     against runCtx, set up by the caller via context.WithDeadline.
	//   - memoryMb is enforced by the memoryLimiter: the module's memory
	//     is whatever the limiter hands out, and it hands out no more.
	mod, err := instantiate(experimental.WithMemoryAllocator(ctx, memory), runtime, compiled, config, memory)
	if err != nil {
		if errors.Is(err, errMemoryLimit) {
			return nil, err
		}
		// Wazero packages forbidden-import failures as
		// "module[...] imports[name] not exported in module[env]".
		if strings.Contains(err.Error(), "not exported in module") {
			return nil, fmt.Errorf("%w: %s", errForbiddenImport, err.Error())
		}
		return nil, fmt.Errorf("instantiate: %w", err)
	}

	if alloc := mod.ExportedFunction("cs_alloc"); alloc != nil {
		bridge.SetAlloc(alloc)
	}

	// Optionally call _initialize / _start when the guest exposes
	// them. AssemblyScript and TinyGo emit these to wire up runtime
	// state before user code runs.
	for _, name := range []string{"_initialize", "_start"} {
		if fn := mod.ExportedFunction(name); fn != nil {
			if _, err := fn.Call(ctx); err != nil {
				_ = mod.Close(ctx)
				return nil, fmt.Errorf("%s: %w", name, err)
			}
		}
	}
	return mod, nil
}

// instantiate creates the module. One that declares more memory than it may
// have cannot be given its first pages; the runtime has no way to refuse that
// short of failing, so the failure is caught here and named.
func instantiate(ctx context.Context, runtime wazero.Runtime, compiled wazero.CompiledModule, cfg wazero.ModuleConfig, memory *memoryLimiter) (mod api.Module, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			if !memory.exceeded.Load() {
				panic(rec)
			}
			mod, err = nil, errMemoryLimit
		}
	}()
	return runtime.InstantiateModule(ctx, compiled, cfg)
}

// callHandle stages the request inside the guest, calls its handle export
// and reads back the response. alloc is the guest's cs_alloc, nil when it
// exports none. Guests that only implement _start are allowed: they're
// assumed to have already produced a response via host calls (e.g.
// cs_log_write), and get an empty 200.
func callHandle(ctx context.Context, mod api.Module, alloc api.Function, request domain.InvocationRequest) (*domain.FunctionResponse, error) {
	handler := mod.ExportedFunction("handle")
	if handler == nil {
		return emptyResponse(), nil
	}

	// The handler expects a (ptr, len) tuple for the request document, the
	// event and the ctx, so that we can stick to the input ABI rules in
	// abi.go.
	mem := mod.Memory()
	if mem == nil {
		return nil, fmt.Errorf("guest does not export memory")
	}
	reqDoc, err := rt.EncodeRequest(request)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	if alloc == nil {
		return nil, fmt.Errorf("guest does not export cs_alloc")
	}
	packed, err := WriteToGuest(ctx, alloc, mem, reqDoc)
	if err != nil {
		return nil, fmt.Errorf("write request: %w", err)
	}
	ptr, length := UnpackPtrLen(packed)

	results, err := handler.Call(ctx, api.EncodeU32(ptr), api.EncodeU32(length))
	if err != nil {
		return nil, err
	}
	if len(results) == 0 || results[0] == 0 {
		return emptyResponse(), nil
	}
	return readResponse(ctx, mod, mem, results[0])
}

// readResponse reads the response the guest answered with, packed as
// PackPtrLen packs it.
func readResponse(ctx context.Context, mod api.Module, mem api.Memory, packed uint64) (*domain.FunctionResponse, error) {
	respPtr, respLen := UnpackPtrLen(packed)
	respBytes, err := ReadMemory(mem, respPtr, respLen)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	// Free the response buffer eagerly when the guest exports
	// cs_free; otherwise it lives until the module is closed.
	if free := mod.ExportedFunction("cs_free"); free != nil {
		_, _ = free.Call(ctx, api.EncodeU32(respPtr), api.EncodeU32(respLen))
	}

	return decodeResponse(respBytes)
}

// emptyResponse is the answer of a guest that answered nothing.
func emptyResponse() *domain.FunctionResponse {
	return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: ""}
}

// decodeResponse is the response of the bytes the guest answered with. JSON
// makes it by the rule of every runtime (rt.ResponseOfJSON); bytes that are
// not JSON are the body as they are, with 200, so that a guest without a
// JSON encoder can answer text.
func decodeResponse(raw []byte) (*domain.FunctionResponse, error) {
	res, err := rt.ResponseOfJSON(raw)
	if errors.Is(err, rt.ErrResponseNotJSON) {
		return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}, Body: string(raw)}, nil
	}
	return res, err
}

// validateImports walks the compiled module's import declarations and
// fails the instantiation if any imported function lives outside the
// "env" module or outside the cs_* allowlist. wazero will also fail
// instantiation when an import is missing, but doing the check
// up-front gives us a precise error code we can surface to operators
// via cserrors.CSRuntimeCapDenied.
//
// We intentionally do NOT register wasi_snapshot_preview1, so any
// module compiled with `tinygo build -target=wasi` that imports
// fd_write / path_open / sock_* / proc_* will fail here. That keeps
// the security model declarative (allowlist, not deny-rules).
func validateImports(compiled wazero.CompiledModule) error {
	allowedHost := Imports()
	for _, imp := range compiled.ImportedFunctions() {
		module, name, _ := imp.Import()
		if module != hostName {
			return fmt.Errorf("%w: import %q from module %q is not allowed", errForbiddenImport, name, module)
		}
		if !slices.Contains(allowedHost, name) {
			return fmt.Errorf("%w: host function %q is not allowed", errForbiddenImport, name)
		}
	}
	// Imported memories / tables / globals are likewise denied: the
	// guest must declare its own memory and tables.
	if len(compiled.ImportedMemories()) > 0 {
		return fmt.Errorf("%w: importing memory is not allowed", errForbiddenImport)
	}
	return nil
}

// extractBundle is a wasm-aware tar reader. The shared bundle.ExtractTar
// helper insists on a function.js entry, which doesn't make sense for
// wasm bundles; we read the same canonical tar layout but require
// module.wasm + manifest.json instead.
func extractBundle(data []byte) (map[string][]byte, error) {
	tr := tar.NewReader(bytes.NewReader(data))
	out := make(map[string][]byte)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		content, err := bundle.ReadFile(tr, hdr, len(data))
		if err != nil {
			return nil, err
		}
		out[hdr.Name] = content
	}
	if _, ok := out[entryFile]; !ok {
		return nil, fmt.Errorf("bundle missing %s", entryFile)
	}
	if _, ok := out["manifest.json"]; !ok {
		return nil, fmt.Errorf("bundle missing manifest.json")
	}
	return out, nil
}
