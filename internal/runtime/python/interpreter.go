package python

import (
	"context"
	_ "embed"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// runtimeSource is the runtime of the interpreter: the interpreter's side of
// the bridge, the streams the function prints to, and the loop that serves
// the requests.
//
//go:embed cs_runtime.py
var runtimeSource string

// moduleSource is the module cs, which the runtime installs and gives the
// bridge.
//
//go:embed cs_module.py
var moduleSource string

// interpreterRun is one run of the interpreter: the limits it is held to, the
// end of what it wrote on its standard error, and the command once it is
// made.
type interpreterRun struct {
	memoryMB int
	// fileBytes is how large a file it writes may grow: its memory, or the
	// quota of its scratch directory when that is less (limitsSource).
	fileBytes int64
	// cpuSeconds is the limit of processor time of the process, and
	// allowance what the invocation it serves now may use of it: all of it,
	// unless the interpreter is kept (kept.go).
	cpuSeconds int
	allowance  int
	// closeProc closes its entries under /proc to the other processes of
	// its user (closeProcSource).
	closeProc  bool
	stderrTail *tailBuffer
	cmd        *exec.Cmd
}

// interpreter is the command that runs function.py in dir for the requests
// the runner sends over the bridge whose ends it inherits, bridgeFiles.
// What it writes on its standard output and standard error goes to stdout
// and stderr.
//
// The -I flag turns on isolated mode (ignore PYTHON* env vars, ignore user
// site-packages). -S suppresses the implicit `import site`, which would
// otherwise pull in arbitrary path hooks from the system. Both flags are
// documented at https://docs.python.org/3/using/cmdline.html.
//
// The bootstrap (chained via -c) closes the descriptors the interpreter
// inherited but its standard streams and the bridge (closeInheritedSource),
// puts the limits of the function on the process (limitsSource), which
// nothing that runs afterwards can lift, closes its entries under /proc to
// the other processes of its user when it runs as that user on Linux
// (closeProcSource), has the interpreter end with this process, which starts
// it, where the system does not (parentWatchSource), then installs the audit
// hook, so that no code of the function runs without it, then runs the
// runtime of the interpreter (cs_runtime.py), which installs the module cs
// (cs_module.py) and serves the requests. See runSource.
func interpreter(ctx context.Context, python3, dir string, run *interpreterRun, stdout, stderr io.Writer, bridgeFiles []*os.File) *exec.Cmd {
	bootstrap := closeInheritedSource() + limitsSource(run.memoryMB, run.cpuSeconds, run.fileBytes)
	if run.closeProc {
		bootstrap += closeProcSource()
	}
	bootstrap += parentWatchSource(os.Getpid()) + runSource()
	//nolint:gosec // G204: python3 is the runner's own interpreter, and the script is the bootstrap above; the function's code is a file it reads.
	cmd := exec.CommandContext(ctx, python3, "-I", "-S", "-c", bootstrap)
	cmd.Dir = dir
	// The request goes over the bridge; standard input is empty.
	cmd.Stdin = nil
	// Scrub the environment: the child only sees PATH (so it can find
	// shared libraries via the dynamic linker on systems that need it)
	// and a TMPDIR rooted inside our scratch dir. No HOME, no PYTHON*,
	// no operator-supplied env. The secrets of the version reach the
	// function through cs.env, over the bridge, never through the
	// environment of the process.
	cmd.Env = childEnv(dir)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.ExtraFiles = bridgeFiles
	return cmd
}

// exitCapabilityDenied is how the interpreter ends when a refusal of the
// audit hook ended the function: EX_NOPERM of sysexits.h. A function that
// exits with it itself is taken at its word.
const exitCapabilityDenied = 77

// exitParentGone is how the interpreter ends itself when the process that
// started it is gone, on the systems where it watches for that
// (parentWatchSource): EX_OSERR of sysexits.h. Nothing reads it then; a
// runner that does read it is not gone, and reports that the interpreter
// took it for gone (exitFailure). A function that exits with it itself is
// taken at its word.
const exitParentGone = 71

// runSource installs the audit hook, then runs the runtime of the
// interpreter, which loads function.py and serves the requests of the
// runner over the bridge. When a refusal of the hook ends the function,
// Python's report of it is printed as for any exception the function did
// not handle, and the interpreter ends with exitCapabilityDenied. A refusal
// the function handled, or one it never raised, does not: only the class of
// the hook's own exception is matched, never a text.
func runSource() string {
	return fmt.Sprintf(`import os as _os, sys as _sys
_cs_audit = {'__name__': '__cs_audit__'}
exec(open(_os.path.join(_os.getcwd(), %[1]q), 'rb').read(), _cs_audit)
_cs_runtime = {'__name__': '__cs_runtime__'}
try:
    _cs_path = _os.path.join(_os.getcwd(), %[2]q)
    exec(compile(open(_cs_path, 'rb').read(), _cs_path, 'exec'), _cs_runtime)
    _cs_runtime['serve'](%[3]d, %[4]d, _os.path.join(_os.getcwd(), %[5]q), _os.path.join(_os.getcwd(), %[6]q), _cs_audit['CapabilityDenied'], %[7]d)
except _cs_audit['CapabilityDenied']:
    import traceback as _tb
    _tb.print_exc()
    _sys.stderr.flush()
    _os._exit(%[8]d)
`, auditFile, runtimeFile, bridgeReadFD, bridgeWriteFD, entryFile, moduleFile, maxFrameBytes, exitCapabilityDenied)
}

// writeScratch writes the bundle, the audit bootstrap, the runtime of the
// interpreter and the module cs into dir. The last three are written after
// the bundle, so that no file of the bundle takes their place.
func writeScratch(dir string, files map[string][]byte) error {
	if err := writeBundleFiles(dir, files); err != nil {
		return err
	}
	for name, source := range map[string][]byte{auditFile: auditHookSource, runtimeFile: []byte(runtimeSource), moduleFile: []byte(moduleSource)} {
		if err := os.WriteFile(filepath.Join(dir, name), source, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// writeBundleFiles spills every file in the bundle into dir. Path
// traversal is already rejected by bundle.BuildCanonical at publish
// time (filepath.Clean returns the same string only when the input is
// safe), but we re-check here so a hand-rolled tar can't escape the
// activation scratch dir on the invoker host.
func writeBundleFiles(dir string, files map[string][]byte) error {
	for name, data := range files {
		clean := filepath.Clean(name)
		if clean != name || strings.HasPrefix(clean, "..") || filepath.IsAbs(clean) {
			return fmt.Errorf("invalid file path %q", name)
		}
		dst := filepath.Join(dir, clean)
		if !strings.HasPrefix(dst, dir+string(os.PathSeparator)) && dst != filepath.Join(dir, clean) {
			return fmt.Errorf("path escapes scratch dir: %q", name)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(dst, data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// childEnv returns a minimal environment for the python3 subprocess.
// PATH is preserved so the dynamic linker can resolve libpython /
// libc, TMPDIR is rooted in the scratch dir, and a sentinel
// CS_RUNTIME=cs-python lets the function introspect which runtime
// it's executing under (matches the cs-js implicit globalThis.cs).
// Nothing else is forwarded; in particular, the invoker-pool's
// secret env (E6.01) is NEVER exposed via process env: cs.env reads
// the secrets over the bridge.
func childEnv(scratchDir string) []string {
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"TMPDIR=" + scratchDir,
		"LANG=C.UTF-8",
		"LC_ALL=C.UTF-8",
		"PYTHONDONTWRITEBYTECODE=1",
		"PYTHONUNBUFFERED=1",
		"CS_RUNTIME=cs-python",
	}
	return env
}
