package wasm

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/tetratelabs/wazero"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// compiledBytesPerByte is about how much memory wazero takes for each byte of
// a module it compiled, in machine code and in the module it decoded: about
// 2.5, measured on a module of 215 KB.
const compiledBytesPerByte = 3

// modules compiles the modules of cs-wasm functions once, and keeps them
// compiled for the invocations that follow. Every invocation still runs its
// module in a wazero runtime and an instance of its own, with its own host
// module: what they share is compiled code, in one wazero.CompilationCache,
// and nothing of the state of a module.
//
// wazero keeps a module compiled in its cache as long as a CompiledModule of
// it is open. The CodeCache of the runner holds one open for each module it
// keeps, and closes it when it lets go of the module; each invocation opens
// one of its own, which its compilation finds in the cache, and closes it
// when it ends.
type modules struct {
	cache       *rt.CodeCache
	compilation wazero.CompilationCache
	// prefix names compilation in the keys of cache, which the runtimes of
	// a program share: what one runner compiled is not in the compilation
	// cache of another.
	prefix string
}

func newModules(cache *rt.CodeCache) *modules {
	compilation := wazero.NewCompilationCache()
	return &modules{cache: cache, compilation: compilation, prefix: fmt.Sprintf("cs-wasm/%p/", compilation)}
}

// newRuntime returns the wazero runtime of an invocation: closed when ctx
// ends, and compiling into the compilation cache of the runner.
func (m *modules) newRuntime(ctx context.Context) wazero.Runtime {
	config := wazero.NewRuntimeConfig().WithCloseOnContextDone(true).WithCompilationCache(m.compilation)
	return wazero.NewRuntimeWithConfig(ctx, config)
}

// compile returns the module of moduleBytes compiled in runtime, the runtime
// of an invocation, and keeps it compiled for the invocations that follow.
// The caller closes what compile returns when the invocation ends.
//
// The time it takes is the invocation's compilation (rt.Compiling), found in
// the cache when the cache holds the module.
func (m *modules) compile(ctx context.Context, runtime wazero.Runtime, moduleBytes []byte) (wazero.CompiledModule, error) {
	done := rt.Compiling(ctx)
	compiled, err := runtime.CompileModule(ctx, moduleBytes)
	if err != nil {
		done(false)
		return nil, err
	}
	digest := sha256.Sum256(moduleBytes)
	key := m.prefix + string(digest[:])
	_, found := m.cache.Get(key)
	if !found {
		m.keep(ctx, runtime, key, moduleBytes)
	}
	done(found)
	return compiled, nil
}

// keep opens a CompiledModule of moduleBytes for the cache to hold, so that
// wazero keeps the module compiled until the cache lets go of it. runtime
// has just compiled the module, so this finds it compiled.
func (m *modules) keep(ctx context.Context, runtime wazero.Runtime, key string, moduleBytes []byte) {
	held, err := runtime.CompileModule(ctx, moduleBytes)
	if err != nil {
		return
	}
	m.cache.Put(key, held, int64(len(moduleBytes))*compiledBytesPerByte, heldModule{held}.release)
}

// heldModule is a CompiledModule that the cache holds open.
type heldModule struct{ compiled wazero.CompiledModule }

// release closes the module once the cache let go of it, which lets wazero
// drop its code. Closing waits for nothing and reads nothing of a context;
// the invocation that compiled the module may be long over by then, and
// what its context carries, such as the secrets of the function, is not
// kept with the code for it.
func (h heldModule) release() { _ = h.compiled.Close(context.Background()) }
