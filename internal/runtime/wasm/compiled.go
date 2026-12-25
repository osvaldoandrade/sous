package wasm

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"

	"github.com/tetratelabs/wazero"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// compiledBytesPerByte is about how much memory a module kept compiled takes
// for each of its bytes: about 2.5 that wazero takes, in machine code and in
// the module it decoded, measured on a module of 215 KB, and 1 for the bytes
// themselves, which the runner keeps to know the module again
// (knownModules).
const compiledBytesPerByte = 4

// modules runs the modules of cs-wasm functions in one wazero runtime that
// outlives invocations, compiles each module once in it, and keeps it
// compiled for the invocations that follow.
//
// The runtime is set up at the first invocation, with the host module, which
// holds no state of an invocation (registerHostModule). Every invocation runs
// its module in an instance of its own, with its own memory and globals,
// and closes it when it ends: what invocations share is the host module and
// compiled code, and nothing of the state of a module. The runtime ends an
// instance whose call outlives the context of the call (CloseOnContextDone),
// which is the invocation's.
//
// The CodeCache of the runner holds the modules it keeps compiled (shared),
// by the digest of their bytes. An invocation holds the module it runs until
// it ends, so that the cache may let go of a module while invocations run
// it.
type modules struct {
	cache       *rt.CodeCache
	compilation wazero.CompilationCache
	// prefix names the runtime in the keys of cache, which the runtimes of
	// a program share: what one runner compiled is not in the runtime of
	// another.
	prefix string
	// known finds the modules the cache holds by their bytes, without
	// computing their digest.
	known *knownModules
	// guest is the configuration of the instances of modules.
	guest wazero.ModuleConfig

	setUp   sync.Once
	runtime wazero.Runtime
	// broken is why the runtime could not be set up; nil once it is.
	broken error
}

func newModules(cache *rt.CodeCache) *modules {
	compilation := wazero.NewCompilationCache()
	return &modules{cache: cache, compilation: compilation, prefix: fmt.Sprintf("cs-wasm/%p/", compilation), known: newKnownModules(), guest: guestConfig()}
}

// start returns the runtime of the runner, which the first call sets up.
// Nothing of an invocation goes into it: it is set up under a context of its
// own, so that it keeps nothing of the context of the invocation that came
// first, such as the secrets of its function.
func (m *modules) start() (wazero.Runtime, error) {
	m.setUp.Do(func() {
		ctx := context.Background()
		config := wazero.NewRuntimeConfig().WithCloseOnContextDone(true).WithCompilationCache(m.compilation)
		runtime := wazero.NewRuntimeWithConfig(ctx, config)
		if err := registerHostModule(ctx, runtime); err != nil {
			_ = runtime.Close(ctx)
			m.broken = fmt.Errorf("host module: %w", err)
			return
		}
		m.runtime = runtime
	})
	return m.runtime, m.broken
}

// compile returns the module of moduleBytes compiled in runtime, the runtime
// of the runner, held for the invocation that asks, and keeps it compiled
// for the invocations that follow. moduleBytes are what the runner read from
// the bundle of the invocation, which nothing changes and which a module
// compiled from them keeps: the invocations that find the bundle open come
// with the same bytes, which are found equal without being read
// (knownModules). The caller releases what compile returns when the
// invocation ends.
//
// The time it takes is the invocation's compilation (rt.Compiling), found in
// the cache when the cache holds the module.
func (m *modules) compile(ctx context.Context, runtime wazero.Runtime, moduleBytes []byte) (*shared, error) {
	done := rt.Compiling(ctx)
	sample := m.known.print(moduleBytes)
	var key string
	if known := m.known.find(sample, moduleBytes); known != nil {
		// The same bytes have the same digest.
		key = known.key
	} else {
		digest := sha256.Sum256(moduleBytes)
		key = m.prefix + string(digest[:])
	}
	if kept, found := m.cache.Get(key); found {
		if module, _ := kept.(*shared); module != nil && module.hold() {
			done(true)
			return module, nil
		}
	}
	compiled, err := runtime.CompileModule(ctx, moduleBytes)
	if err != nil {
		done(false)
		return nil, err
	}
	module := &shared{compiled: compiled, source: moduleBytes, key: key, print: sample, known: m.known, holds: 1}
	// Known before the cache may let go of it, and forgotten when it does. A
	// module the cache does not take is let go of at once, and closed once
	// this invocation releases it.
	m.known.add(module)
	m.cache.Put(key, module, int64(len(moduleBytes))*compiledBytesPerByte, module.evicted)
	done(false)
	return module, nil
}

// shared is a module compiled in the runtime of a runner, which the cache and
// the invocations that run it hold. Once the cache let go of it and no
// invocation holds it, it is closed, which lets wazero drop its code.
type shared struct {
	compiled wazero.CompiledModule
	// source are the bytes the module was compiled from, which nothing
	// changes, key names it in the cache and print is the fingerprint of
	// source (knownModules).
	source []byte
	key    string
	print  fingerprint
	// known is where the runner knows the module by its bytes.
	known *knownModules

	mu sync.Mutex
	// holds counts the invocations that hold the module.
	holds int
	// dropped says that the cache let go of the module, and closed that it
	// was closed.
	dropped, closed bool
}

// hold takes the module for an invocation, which releases it when it ends.
// It reports false for a module that was closed already: the cache let go of
// it as it was looked up.
func (s *shared) hold() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.holds++
	return true
}

// release lets go of the module for the invocation of ctx, which held it.
func (s *shared) release(ctx context.Context) {
	s.mu.Lock()
	s.holds--
	s.mu.Unlock()
	s.closeIfUnused(ctx)
}

// evicted lets go of the module for the cache, which calls it once it let go
// of the module. The invocation that compiled the module may be long over by
// then, and what its context carries, such as the secrets of the function,
// is not kept with the code for it: closing waits for nothing and reads
// nothing of a context.
func (s *shared) evicted() {
	s.known.forget(s)
	s.mu.Lock()
	s.dropped = true
	s.mu.Unlock()
	s.closeIfUnused(context.Background())
}

// closeIfUnused closes the module once nothing holds it.
func (s *shared) closeIfUnused(ctx context.Context) {
	s.mu.Lock()
	unused := s.dropped && s.holds == 0 && !s.closed
	if unused {
		s.closed = true
	}
	s.mu.Unlock()
	if unused {
		_ = s.compiled.Close(ctx)
	}
}
