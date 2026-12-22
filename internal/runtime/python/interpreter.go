package python

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// interpreterRun is one run of the interpreter: the limits it is held to,
// what it writes, and the command once it is made.
type interpreterRun struct {
	memoryMB   int
	cpuSeconds int
	stdout     *boundedBuffer
	stderr     *boundedBuffer
	cmd        *exec.Cmd
}

// interpreter is the command that runs function.py in dir, with the request
// document on its stdin.
//
// The -I flag turns on isolated mode (ignore PYTHON* env vars, ignore user
// site-packages). -S suppresses the implicit `import site`, which would
// otherwise pull in arbitrary path hooks from the system. Both flags are
// documented at https://docs.python.org/3/using/cmdline.html.
//
// The bootstrap script (chained via -c) installs the audit hook FIRST so
// user code never executes without the gate, then exec()s function.py with
// the request JSON wired up to a module-level `event` and `ctx` plus a real
// sys.stdin pipe. We deliberately keep this inline rather than calling exec
// via a file because a single -c argument prevents the user from shadowing
// the audit bootstrap by shipping their own __cs_audit.py. See runSource.
//
// Before either, the interpreter takes on the limits of the function
// (limitsSource), which nothing that runs afterwards can lift.
func interpreter(ctx context.Context, python3, dir string, reqJSON []byte, run *interpreterRun) *exec.Cmd {
	bootstrap := limitsSource(run.memoryMB, run.cpuSeconds) + runSource()
	//nolint:gosec // G204: python3 is the runner's own interpreter, and the script is the bootstrap above; the function's code is a file it reads.
	cmd := exec.CommandContext(ctx, python3, "-I", "-S", "-c", bootstrap)
	cmd.Dir = dir
	cmd.Stdin = bytes.NewReader(reqJSON)
	// Scrub the environment: the child only sees PATH (so it can find
	// shared libraries via the dynamic linker on systems that need it)
	// and a TMPDIR rooted inside our scratch dir. No HOME, no PYTHON*,
	// no operator-supplied env. The cs.env.* surface is deferred to
	// the embedded adapter; surfacing the invoker-pool's secret map
	// through process env would defeat the whole point of E6.01.
	cmd.Env = childEnv(dir)
	cmd.Stdout = run.stdout
	cmd.Stderr = run.stderr
	return cmd
}

// exitCapabilityDenied is how the interpreter ends when a refusal of the
// audit hook ended the function: EX_NOPERM of sysexits.h. A function that
// exits with it itself is taken at its word.
const exitCapabilityDenied = 77

// runSource installs the audit hook, then runs function.py. When a refusal of
// the hook ends the function, Python's report of it is printed as for any
// exception the function did not handle, and the interpreter ends with
// exitCapabilityDenied. A refusal the function handled, or one it never
// raised, does not: only the class of the hook's own exception is matched,
// never a text.
func runSource() string {
	return fmt.Sprintf(`import os as _os, sys as _sys
_cs_audit = {'__name__': '__cs_audit__'}
exec(open(_os.path.join(_os.getcwd(), %q), 'rb').read(), _cs_audit)
try:
    exec(open(_os.path.join(_os.getcwd(), %q), 'rb').read(), {'__name__': '__main__'})
except _cs_audit['CapabilityDenied']:
    import traceback as _tb
    _tb.print_exc()
    _sys.stderr.flush()
    _os._exit(%d)
`, auditFile, entryFile, exitCapabilityDenied)
}

// writeScratch writes the bundle and the audit bootstrap into dir.
func writeScratch(dir string, files map[string][]byte) error {
	if err := writeBundleFiles(dir, files); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, auditFile), auditHookSource, 0o600)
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
// secret env (E6.01) is NEVER exposed via process env — the cs.env
// surface will live in the embedded adapter follow-up.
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
