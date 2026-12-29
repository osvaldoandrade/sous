// Package python implements the cs-python runtime adapter.
//
// An activation spawns a `python3 -I -S` child, hands it the canonical
// bundle layout extracted to a scratch directory of its own, and talks to it
// over a bridge: two pipes the child inherits as descriptors 3 and 4,
// carrying length-prefixed JSON frames (frame.go, protocol.go). The child
// loads function.py and calls its handler(event, ctx) with the request the
// runner sends; the handler's host calls (the module cs) come back over the
// bridge to the invocation's runtime.Host, which serves them as it serves
// those of cs-js and cs-wasm (dispatch.go); and the handler's value goes back
// over the bridge as the answer, so that nothing the function prints changes
// it. What the child writes on standard output and standard error becomes
// the activation's log. The Runner type satisfies the same Execute signature
// as the cs-js runner so cs-invoker-pool and the in-process CLI can route
// between adapters without conditional code at the call site.
//
// In a function's process (Wiring.KeepPython) the child of an activation
// that answered serves the next activation of the same version of the same
// function, with the same secrets: the bridge numbers its requests, and the
// runner sends the next one to the child it kept (kept.go).
//
// Why a subprocess? Embedding CPython (cgo, or gopy) brings a hard build
// dependency that would block CI for every Go-only contributor. The
// subprocess adapter runs on every box that has `python3` on PATH and ships
// zero new go.mod dependencies.
//
// Capability gates
//
//	Every host call is checked on the Go side of the bridge, by the host of
//	the invocation: the manifest's prefixes, ops, topics and hosts, the
//	tenant's egress policy and the block of private addresses, exactly as for
//	cs-js. Inside the child, a small bootstrap (host.go) registers a
//	sys.addaudithook that blocks os.system, subprocess.Popen, os.exec*,
//	socket.socket and more: a function reaches the network only through
//	cs.http.fetch. The hook is defence in depth, NOT a hermetic sandbox:
//	Python introspection can usually defeat an in-process hook given enough
//	effort.
//
//	On Linux the interpreter of an invoker runs, by default, in namespaces of
//	its own (Wiring.IsolatePython): it sees its scratch directory and its
//	own processes, has no network, and runs as an unprivileged user. See
//	sandbox_linux.go.
//
//	An interpreter ends with the process that started it. On Linux the
//	system ends it (parent_linux.go). Elsewhere a thread of the interpreter
//	watches for the end of that process and ends the interpreter
//	(parent_other.go): like the hook, it runs in the process of the function
//	and holds as far as the function lets it.
package python

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os/exec"
	goruntime "runtime"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// entryFile is the canonical name of the Python module inside a
// cs-python bundle. The bundle tar must contain manifest.json plus
// this file; everything else is ignored at execute time. The control
// plane rejects bundles whose manifest declares "cs-python" but ships
// any other entry name at publish time (manifest validation).
const entryFile = "function.py"

// auditFile is the bootstrap installed into the activation tempdir.
// It registers sys.addaudithook before importing user code so a
// best-effort capability gate is in place from the first byte the
// runtime executes. See packageDoc above for the security caveats.
const auditFile = "__cs_audit.py"

// runtimeFile is the runtime of the interpreter, cs_runtime.py, and
// moduleFile the module cs, cs_module.py, as they are installed next to
// function.py.
const (
	runtimeFile = "__cs_runtime.py"
	moduleFile  = "__cs_module.py"
)

// Runner is the cs-python execution adapter. Each call to Execute extracts
// the bundle to a fresh tempdir, spawns `python3`, and serves the bridge of
// the invocation until the interpreter answered or ended; a Runner that keeps
// interpreters takes the one it kept instead, when it may serve the
// invocation. The Runner is reusable across invocations and safe for
// concurrent use: the interpreter it keeps serves one invocation at a time.
type Runner struct {
	kv                  rt.KVProvider
	codeq               rt.CodeQProvider
	cadence             rt.CadenceProvider
	workflows           rt.CadenceWorkflows
	invoker             rt.FunctionInvoker
	httpClient          *http.Client
	allowPrivateIPCheck bool
	maxResultBytes      int
	maxErrorBytes       int
	maxLogBytes         int
	// python3Path is the resolved python3 binary used by Execute. Tests
	// override it to point at a stub when needed; production callers
	// leave it empty so the Runner resolves "python3" from PATH at each
	// invocation (giving the operator the option to swap the binary on
	// the running pod without restarting cs-invoker-pool).
	python3Path string
	// lookPath finds the program of a name on the PATH: exec.LookPath, but
	// in tests that count the searches.
	lookPath func(name string) (string, error)
	// isolate runs each interpreter in namespaces of its own, where the
	// system has them (Wiring.IsolatePython).
	isolate bool
	// keep keeps the interpreter of an invocation that answered for the next
	// invocation of the same version (Wiring.KeepPython), in kept.
	keep bool
	kept keptSlot
	// scratch is how many bytes the scratch directory of an interpreter may
	// hold besides the files it starts with (Wiring.PythonScratchMB).
	scratch int64
	// meter measures the processor time of the interpreters: nil on systems
	// where the runner goes by what they say (systemCPUMeter).
	meter *cpuMeter
	// bundles keeps open the bundles the runner was given.
	bundles *rt.OpenBundles
}

// NewRunner returns a Runner wired with the same provider surface as
// the cs-js runner: the host calls of its functions use kv and codeq.
// Passing nil for any provider installs the default: keys in memory, and
// messages dropped. Zero or negative size caps fall back to the cs-js
// defaults so the three adapters produce identical truncation behaviour
// for parity fixtures.
func NewRunner(kv rt.KVProvider, codeq rt.CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	return New(rt.Wiring{KV: kv, CodeQ: codeq, MaxResultBytes: maxResultBytes, MaxErrorBytes: maxErrorBytes, MaxLogBytes: maxLogBytes})
}

// New returns the cs-python runtime wired as w says, as the cs-js runtime of
// the same Wiring is (runtime.New): the requests of its functions leave
// through w.HTTPClient, or a client of its own. With w.IsolatePython, the
// program must call RunIfSandbox first thing in main.
func New(w rt.Wiring) *Runner {
	w = w.WithDefaults()
	r := &Runner{
		kv:                  w.KV,
		codeq:               w.CodeQ,
		cadence:             w.Cadence,
		workflows:           w.Workflows,
		invoker:             w.Invoker,
		httpClient:          w.HTTPClient,
		allowPrivateIPCheck: !w.AllowPrivateHosts,
		maxResultBytes:      w.MaxResultBytes,
		maxErrorBytes:       w.MaxErrorBytes,
		maxLogBytes:         w.MaxLogBytes,
		isolate:             w.IsolatePython,
		keep:                w.KeepPython,
		scratch:             int64(w.PythonScratchMB) << 20,
		meter:               systemCPUMeter(),
		lookPath:            exec.LookPath,
		bundles:             w.Bundles,
	}
	if r.httpClient == nil {
		r.httpClient = egress.NewHTTPClient(func() bool { return r.allowPrivateIPCheck })
	}
	return r
}

// services are what the hosts of the runner serve the calls of functions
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

// SetAllowPrivateIPCheck turns the check against private addresses on or
// off, as the cs-js runner's method of the same name does. Tests that serve
// on loopback turn it off.
func (r *Runner) SetAllowPrivateIPCheck(enabled bool) { r.allowPrivateIPCheck = enabled }

// Name implements the runtime.Handler interface: the Runner is the
// Executor a runtime.Registry holds for cs-python.
func (r *Runner) Name() string { return domain.RuntimeCSPython }

// Execute runs the function.py shipped in bundleBytes. The signature
// mirrors the cs-js Runner.Execute contract so cs-invoker-pool and the
// local CLI can dispatch by manifest.runtime without conditional code
// in the call site. ExecutionOutput is the shared shape defined by
// internal/runtime.
func (r *Runner) Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) rt.ExecutionOutput {
	start := time.Now()
	// The manifest and the files are read once for these bytes, at their
	// first invocation, and so is their digest (see rt.OpenBundles).
	opened := r.bundles.Open(bundleBytes)
	read := rt.ReadBundle(opened, readBundle)
	if read.failure != nil {
		return read.failure.Outcome(start)
	}
	manifest, files := read.manifest, read.files
	python3 := r.python3Path
	if python3 == "" {
		python3 = "python3"
	}

	timeout := invocationTimeout(request, manifest)
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	reqJSON, err := rt.EncodeRequest(request)
	if err != nil {
		return rt.Failed("MarshalError", err.Error(), cserrors.CSRuntimeException, start)
	}
	memoryMB := rt.MemoryLimitMB(ctx, manifest)
	// The processor time the invocation may use: until its deadline, and a
	// little.
	allowance := int(math.Ceil(timeout.Seconds())) + 1
	key := ""
	if r.keep {
		key = keyOf(request, opened.Sum(), rt.EnvFromContext(ctx), memoryMB, python3)
	}
	p, err := r.interpreterFor(ctx, key, python3, files, memoryMB, allowance)
	if err != nil {
		errType := "BridgeError"
		var failed *startFailure
		if errors.As(err, &failed) {
			errType = failed.errType
		}
		return rt.Failed(errType, err.Error(), cserrors.CSRuntimeException, start)
	}

	// The host takes the secrets out of what the function logs or fails
	// with, as it does for every runtime.
	host := rt.NewHost(ctx, r.services(), manifest.Capabilities, request)
	ended, err := p.call(runCtx, host, reqJSON, r.keep)
	if err != nil {
		p.stop()
		return rt.Failed("BridgeError", err.Error(), cserrors.CSRuntimeException, start)
	}
	out := rt.ExecutionOutput{Status: "error"}
	out.Logs, out.Truncated = host.Logs()
	r.settle(runCtx, &out, host, p.run, ended)
	// An interpreter whose scratch directory passed its quota is not kept:
	// it ends, and the directory goes with it.
	if r.keep && fitForMore(p, ended) && p.where.withinQuota() {
		r.kept.put(p)
	} else {
		p.stop()
	}
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// interpreterFor returns the interpreter that serves an invocation whose
// allowance of processor time is allowance seconds: the one the runner keeps
// for key, when it may serve it, or one it starts in a place of its own, with
// the scratch of files, held to memoryMB. A failure to start one is a
// *startFailure.
func (r *Runner) interpreterFor(ctx context.Context, key, python3 string, files map[string][]byte, memoryMB, allowance int) (*interp, error) {
	if r.keep {
		if p := r.kept.take(key, allowance); p != nil {
			p.run.allowance = allowance
			return p, nil
		}
	}
	// Only an interpreter that has to be started is looked for: one that is
	// kept runs already, and searching the PATH for it at every invocation
	// took a fifth of what such an invocation takes.
	if _, err := r.lookPath(python3); err != nil {
		return nil, &startFailure{errType: "RuntimeUnavailable", err: fmt.Errorf("python3 not on PATH: %w", err)}
	}
	run := &interpreterRun{
		memoryMB:   memoryMB,
		fileBytes:  min(int64(memoryMB)<<20, r.scratch),
		cpuSeconds: allowance,
		allowance:  allowance,
		// On Linux an interpreter in namespaces of its own is out of sight
		// of the others; one that runs as the user of the server closes
		// itself to them.
		closeProc:  goruntime.GOOS == "linux" && !r.isolate,
		stderrTail: &tailBuffer{max: r.maxErrorBytes},
	}
	if r.keep {
		run.cpuSeconds += int(keptCPUSlack / time.Second)
	}
	// Every interpreter gets a scratch directory of its own, removed when it
	// ends, and runs where its place says.
	where, err := openPlace(r.isolate, r.scratch)
	if err != nil {
		return nil, &startFailure{errType: "TempDirError", err: err}
	}
	if err := writeScratch(where.scratch(), files); err != nil {
		where.remove()
		return nil, &startFailure{errType: "TempDirError", err: err}
	}
	p, err := startInterpreter(ctx, python3, where, run, r.meter)
	if err != nil {
		where.remove()
		return nil, &startFailure{errType: "BridgeError", err: err}
	}
	p.key = key
	return p, nil
}

// startFailure is why no interpreter could be started for an invocation, and
// the type of the error the invocation fails with.
type startFailure struct {
	errType string
	err     error
}

func (f *startFailure) Error() string { return f.err.Error() }

func (f *startFailure) Unwrap() error { return f.err }

// Close ends the interpreter the runner keeps. The runner still runs
// invocations afterwards, and keeps no interpreter for the next.
func (r *Runner) Close() { r.kept.close() }

// invocationTimeout is how long the function may run: until the deadline of
// the request, or for the timeout of its manifest when the request has no
// deadline ahead.
func invocationTimeout(request domain.InvocationRequest, manifest domain.Manifest) time.Duration {
	deadline := time.UnixMilli(request.DeadlineMS)
	if deadline.IsZero() || deadline.Before(time.Now()) {
		deadline = time.Now().Add(time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond)
	}
	timeout := time.Until(deadline)
	if timeout <= 0 {
		timeout = time.Duration(manifest.Limits.TimeoutMS) * time.Millisecond
	}
	return timeout
}

// The Runner is what a runtime.Registry holds for cs-python.
var _ rt.Executor = (*Runner)(nil)
