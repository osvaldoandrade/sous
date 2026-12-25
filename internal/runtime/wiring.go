package runtime

import "net/http"

// The sizes an outcome is cut to when a Wiring leaves them at zero.
const (
	DefaultMaxResultBytes = 256 * 1024
	DefaultMaxErrorBytes  = 64 * 1024
	DefaultMaxLogBytes    = 1024 * 1024
)

// DefaultPythonScratchMB is how many megabytes the scratch directory of a
// cs-python interpreter may hold, besides the files of its bundle, when a
// Wiring leaves it at zero.
const DefaultPythonScratchMB = 64

// Wiring is what a runtime gives the functions it runs besides their code
// and their request: where their keys live, where their messages go, how
// large their outcome may be, and how their requests leave the process.
// Every runtime is built from one, so that a program wires them alike.
type Wiring struct {
	// KV keeps the keys of functions (cs.kv). Nil keeps them in memory.
	KV KVProvider
	// CodeQ publishes the messages of functions (cs.codeq). Nil drops them.
	CodeQ CodeQProvider
	// Cadence records the heartbeats of the Cadence activities functions
	// run as (cs.cadence.heartbeat). Nil makes a heartbeat fail.
	Cadence CadenceProvider
	// Workflows starts and talks to the workflows of the Cadence domains of
	// tenants for functions (cs.cadence.startWorkflow and the calls beside
	// it). Nil makes such a call fail with CS_CADENCE_UNAVAILABLE.
	Workflows CadenceWorkflows
	// MaxResultBytes, MaxErrorBytes and MaxLogBytes cut the result, the
	// error and the log of an outcome. Zero or less is the default.
	MaxResultBytes int
	MaxErrorBytes  int
	MaxLogBytes    int
	// HTTPClient sends the requests of functions (cs.http). Nil gives each
	// runtime a client of its own; a process that builds several runtimes
	// passes one, so that they share its transport. The client checks the
	// addresses it dials itself (see egress.NewHTTPClient).
	HTTPClient *http.Client
	// AllowPrivateHosts lets functions reach private addresses. Only tests
	// that serve on loopback set it.
	AllowPrivateHosts bool
	// IsolatePython runs each cs-python interpreter in Linux namespaces of
	// its own, and fails the function when the system cannot create them
	// (cs_invoker_pool.isolation.python). False runs it as the user of the
	// program. Other systems have no such namespaces and ignore it.
	IsolatePython bool
	// KeepPython keeps the cs-python interpreter of an invocation alive for
	// the next invocation of the same version of the same function, with the
	// same secrets, which then finds the handler imported. A function's
	// process of the invoker sets it: it runs one function, one invocation
	// at a time. False starts an interpreter for each invocation.
	KeepPython bool
	// PythonScratchMB is how many megabytes the scratch directory of a
	// cs-python interpreter, which is its working directory and its /tmp, may
	// hold besides the files of its bundle
	// (cs_invoker_pool.limits.python_scratch_mb). Zero or less is
	// DefaultPythonScratchMB. In namespaces of its own the interpreter
	// cannot write more; elsewhere one that left more is not kept.
	PythonScratchMB int
	// Invoker runs the functions that functions call (cs.invoke). Nil makes
	// such a call fail with CS_INVOKER_UNAVAILABLE.
	Invoker FunctionInvoker
	// Code keeps what the runtimes compiled from the code of functions, so
	// that each is compiled once (see CodeCache). Nil gives each runtime a
	// cache of its own, of DefaultCodeCacheBytes; a program passes one, so
	// that its runtimes share one bound.
	Code *CodeCache
	// Bundles keeps open the bundles the runtimes were given, so that each
	// is unpacked, parsed and hashed once (see OpenBundles). Nil gives each
	// runtime one of its own, of DefaultOpenBundles and
	// DefaultOpenBundleBytes; a program passes one, so that its runtimes
	// share one bound.
	Bundles *OpenBundles
}

// WithDefaults returns w with every field left empty set to its default.
// HTTPClient stays as it is: a runtime without one builds its own.
func (w Wiring) WithDefaults() Wiring {
	if w.KV == nil {
		w.KV = NewMemoryKV()
	}
	if w.CodeQ == nil {
		w.CodeQ = NopCodeQ{}
	}
	if w.MaxResultBytes <= 0 {
		w.MaxResultBytes = DefaultMaxResultBytes
	}
	if w.MaxErrorBytes <= 0 {
		w.MaxErrorBytes = DefaultMaxErrorBytes
	}
	if w.MaxLogBytes <= 0 {
		w.MaxLogBytes = DefaultMaxLogBytes
	}
	if w.PythonScratchMB <= 0 {
		w.PythonScratchMB = DefaultPythonScratchMB
	}
	if w.Code == nil {
		w.Code = NewCodeCache(DefaultCodeCacheBytes)
	}
	if w.Bundles == nil {
		w.Bundles = NewOpenBundles(DefaultOpenBundles, DefaultOpenBundleBytes)
	}
	return w
}

// Assembler builds the registry of the runtimes a program runs functions
// on, wired as w says: the adapters of the runtimes other than cs-js, over
// the slots of Placeholders. The composition root of the program provides
// it, and whoever runs functions calls it once with what it gives them.
type Assembler func(w Wiring) *Registry

// Build returns the registry a builds for w. A nil Assembler builds the
// slots alone: such a program runs cs-js functions, and fails those of
// another runtime with CS_RUNTIME_UNSUPPORTED.
func (a Assembler) Build(w Wiring) *Registry {
	if a == nil {
		return NewRegistry(Placeholders()...)
	}
	return a(w)
}
