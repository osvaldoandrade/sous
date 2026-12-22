// Package python implements the cs-python runtime adapter.
//
// v0.1 ships a subprocess-based execution model: every activation spawns
// a fresh `python3 -I -S` child, hands it the canonical bundle layout
// extracted to a per-activation tempdir, and reads back the
// FunctionResponse over stdout. The Runner type satisfies the same
// Execute signature as the cs-js runner so cs-invoker-pool and the
// in-process CLI can route between adapters without conditional code at
// the call site (see internal/runtime/runner.go selectRunner).
//
// Why subprocess for v0.1? The CPython-embed path (linking libpython
// via cgo, or going through gopy) brings a hard build dependency that
// would block CI for every Go-only contributor. The subprocess adapter
// gets us a working cs-python end-to-end today, runs on every box that
// has `python3` on PATH, and ships zero new go.mod dependencies. The
// production adapter is tracked as a follow-up issue and will replace
// the runner body without touching the registry wiring or the manifest
// contract.
//
// Capability gates
//
//	v0.1 best-effort: a small bootstrap script (cs_audit.py) installed
//	into the activation tempdir registers a sys.addaudithook that
//	blocks os.system, subprocess.Popen, os.exec*, and socket.socket.
//	The hook lives inside the child process and provides defence-in-
//	depth, NOT a hermetic sandbox — Python introspection can usually
//	defeat an in-process hook given enough effort. The full capability
//	model (cs.kv.*, cs.codeq.publish, cs.http.fetch, egress allowlist,
//	private-IP block) is intentionally deferred to the embedded-CPython
//	adapter, where in-process host bridges replace the stdout pipe.
//
//	On Linux the interpreter of an invoker runs, by default, in
//	namespaces of its own (Wiring.IsolatePython): it sees its scratch
//	directory and its own processes, has no network, and runs as an
//	unprivileged user. See sandbox_linux.go.
//
// Wire format
//
//	The child reads ONE JSON document from stdin (the api.InvocationRequest)
//	and writes ONE JSON document to stdout (an api.FunctionResponse-shaped
//	object — `{statusCode, headers, body, isBase64Encoded}` or a bare value
//	wrapped to {statusCode:200,body:<json>}). Anything the child writes to
//	stderr is captured line-by-line as log output, mirroring cs.log.* in
//	cs-js. The protocol is documented in wiki/Creating-Functions-Python.md.
package python

import (
	"context"
	"math"
	"os/exec"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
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

// Runner is the cs-python execution adapter. Each call to Execute
// extracts the bundle to a fresh tempdir, spawns `python3`, pipes the
// request in via stdin, and reads the response from stdout. The
// Runner itself is reusable across invocations and safe for concurrent
// use because no per-invocation state lives on it.
type Runner struct {
	kv             rt.KVProvider
	codeq          rt.CodeQProvider
	maxResultBytes int
	maxErrorBytes  int
	maxLogBytes    int
	// python3Path is the resolved python3 binary used by Execute. Tests
	// override it to point at a stub when needed; production callers
	// leave it empty so the Runner resolves "python3" from PATH at each
	// invocation (giving the operator the option to swap the binary on
	// the running pod without restarting cs-invoker-pool).
	python3Path string
	// isolate runs each interpreter in namespaces of its own, where the
	// system has them (Wiring.IsolatePython).
	isolate bool
}

// NewRunner returns a Runner wired with the same provider surface as
// the cs-js runner. The KV / CodeQ providers are accepted for parity
// with the cs-js / cs-wasm constructors but are NOT wired into the
// subprocess in v0.1 — see the package doc for the deferred host API
// surface. Passing nil for any provider installs the default no-op.
// Zero or negative size caps fall back to the cs-js defaults so the
// three adapters produce identical truncation behaviour for parity
// fixtures.
func NewRunner(kv rt.KVProvider, codeq rt.CodeQProvider, maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	return New(rt.Wiring{KV: kv, CodeQ: codeq, MaxResultBytes: maxResultBytes, MaxErrorBytes: maxErrorBytes, MaxLogBytes: maxLogBytes})
}

// New returns the cs-python runtime wired as w says. The interpreter makes
// no requests through the platform, so w.HTTPClient and
// w.AllowPrivateHosts do not apply to it. With w.IsolatePython, the program
// must call RunIfSandbox first thing in main.
func New(w rt.Wiring) *Runner {
	w = w.WithDefaults()
	return &Runner{
		kv:             w.KV,
		codeq:          w.CodeQ,
		maxResultBytes: w.MaxResultBytes,
		maxErrorBytes:  w.MaxErrorBytes,
		maxLogBytes:    w.MaxLogBytes,
		isolate:        w.IsolatePython,
	}
}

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
	files, err := bundle.ExtractTar(bundleBytes)
	if err != nil {
		return rt.Failed("BundleError", err.Error(), cserrors.CSValidationManifest, start)
	}
	manifest, err := domain.ParseManifest(files["manifest.json"])
	if err != nil {
		return rt.Failed("ManifestError", err.Error(), cserrors.CSValidationManifest, start)
	}
	if len(files[entryFile]) == 0 {
		return rt.Failed("BundleError", "bundle missing "+entryFile, cserrors.CSValidationManifest, start)
	}
	python3 := r.python3Path
	if python3 == "" {
		python3 = "python3"
	}
	if _, err := exec.LookPath(python3); err != nil {
		return rt.Failed("RuntimeUnavailable", "python3 not on PATH: "+err.Error(), cserrors.CSRuntimeException, start)
	}

	timeout := invocationTimeout(request, manifest)
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Every activation gets a scratch directory of its own, removed when
	// it ends, and the interpreter runs where its place says.
	where, err := openPlace(r.isolate)
	if err != nil {
		return rt.Failed("TempDirError", err.Error(), cserrors.CSRuntimeException, start)
	}
	defer where.remove()
	if err := writeScratch(where.scratch(), files); err != nil {
		return rt.Failed("TempDirError", err.Error(), cserrors.CSRuntimeException, start)
	}
	reqJSON, err := rt.EncodeRequest(request)
	if err != nil {
		return rt.Failed("MarshalError", err.Error(), cserrors.CSRuntimeException, start)
	}

	run := &interpreterRun{
		memoryMB:   rt.MemoryLimitMB(ctx, manifest),
		cpuSeconds: int(math.Ceil(timeout.Seconds())) + 1,
		stdout:     &boundedBuffer{max: stdoutLimit(r.maxResultBytes)},
		stderr:     &boundedBuffer{max: r.maxLogBytes},
	}
	run.cmd = interpreter(runCtx, python3, where.workDir(), reqJSON, run)
	// The interpreter ends with the process that started it, even if it left
	// that process's group.
	execErr := where.run(run.cmd)
	durationMS := time.Since(start).Milliseconds()

	out := rt.ExecutionOutput{
		Status:     "error",
		Logs:       run.stderr.Lines(),
		Truncated:  run.stdout.Truncated() || run.stderr.Truncated(),
		DurationMS: durationMS,
	}
	r.settle(runCtx, &out, run, execErr)
	return out
}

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
