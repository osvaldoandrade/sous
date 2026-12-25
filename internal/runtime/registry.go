package runtime

import (
	"context"
	"sort"
	"sync"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Handler is a runtime known by its name, such as cs-js, cs-python or
// cs-wasm. A Handler that only has a name is a slot: it lets a program know
// the runtime, and runs nothing.
type Handler interface {
	// Name returns the canonical runtime identifier (e.g. "cs-js").
	Name() string
}

// Executor is a Handler that runs functions: the adapters of the cs-python
// and cs-wasm runtimes are Executors. The cs-js Runner runs cs-js itself and
// hands a function of another runtime to the Executor its Registry holds for
// that runtime (see New).
//
// The bytes of a bundle given to Execute are never changed afterwards, by
// the caller or by the Executor: a runtime keeps what it read from them for
// the invocations that come with the same bytes (see OpenBundles).
type Executor interface {
	Handler
	Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) ExecutionOutput
}

// Registry holds the runtimes of a program by name. The composition root of
// the program builds one and passes it to whoever dispatches a function by
// its runtime; no runtime registers itself.
//
// The registry is safe for concurrent use.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewRegistry returns a Registry that holds handlers, registered in their
// order: a later handler of a name replaces an earlier one.
func NewRegistry(handlers ...Handler) *Registry {
	r := &Registry{handlers: make(map[string]Handler, len(handlers))}
	for _, h := range handlers {
		r.Register(h)
	}
	return r
}

// Placeholders returns a slot for every runtime the manifest accepts
// (domain.SupportedManifestRuntimes). A registry built on them knows every
// runtime name, and a function of a runtime whose adapter a program does not
// wire fails with CS_RUNTIME_UNSUPPORTED instead of running elsewhere. The
// cs-js slot stays a slot: the cs-js Runner runs those functions itself.
func Placeholders() []Handler {
	slots := make([]Handler, 0, len(domain.SupportedManifestRuntimes))
	for _, name := range domain.SupportedManifestRuntimes {
		slots = append(slots, SimpleHandler{N: name})
	}
	return slots
}

// Register installs a handler under its declared Name. A second
// registration for the same name overwrites the previous handler, so that an
// adapter replaces the slot of its runtime. Names are case-sensitive and
// must match the runtime identifier used in the manifest.
func (r *Registry) Register(h Handler) {
	if r == nil || h == nil {
		return
	}
	name := h.Name()
	if name == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[name] = h
}

// Lookup returns the handler registered under name. The boolean indicates
// whether a handler is installed.
func (r *Registry) Lookup(name string) (Handler, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[name]
	return h, ok
}

// Has reports whether a handler is registered for name.
func (r *Registry) Has(name string) bool {
	_, ok := r.Lookup(name)
	return ok
}

// Executor returns the Executor registered under name. It reports false when
// nothing is registered under name, and when what is registered is a slot.
func (r *Registry) Executor(name string) (Executor, bool) {
	h, ok := r.Lookup(name)
	if !ok || h == nil {
		return nil, false
	}
	exec, ok := h.(Executor)
	return exec, ok
}

// Names returns the sorted list of registered runtime identifiers. The
// slice is a fresh copy and safe to mutate.
func (r *Registry) Names() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.handlers))
	for name := range r.handlers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// EnsureSupported returns a typed CSError when the runtime is not
// registered, which a caller answers with HTTP 400 CS_RUNTIME_UNSUPPORTED.
func (r *Registry) EnsureSupported(name string) error {
	if r.Has(name) {
		return nil
	}
	return cserrors.New(cserrors.CSRuntimeUnsupported, "runtime not supported: "+name)
}

// SimpleHandler is a slot: a Handler with a name and nothing to run. See
// Placeholders.
type SimpleHandler struct{ N string }

// Name implements Handler.
func (s SimpleHandler) Name() string { return s.N }
