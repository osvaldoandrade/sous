package python

import "fmt"

// auditHookSource is the Python bootstrap installed into every
// activation tempdir. It registers a sys.addaudithook that denies the
// most obvious capability-escape gadgets, then exposes a single
// helper, _cs_log(level, message), that writes a structured stderr
// line the Go side picks up as a log entry.
//
// IMPORTANT: this is a best-effort gate, not a hermetic sandbox. A
// determined adversary inside the Python interpreter can defeat an
// in-process audit hook through native-module loading or by
// rebinding sys.audit; the production capability model lives in the
// embedded CPython adapter follow-up where host bridges replace the
// stdout pipe. See the package doc in runner.go for the threat model
// caveats and wiki/Creating-Functions-Python.md "Security caveats".
//
// The script is kept as raw bytes (not //go:embed) to avoid a build-
// time file dependency and to make the gate easy to audit inline.
var auditHookSource = []byte(`# cs-python audit bootstrap (v0.1 subprocess MVP)
# Installed by internal/runtime/python.Runner before every activation.
# Blocks the most obvious capability-escape gadgets via sys.addaudithook.
# See internal/runtime/python/host.go for the threat model caveats.
import sys

_CS_BLOCKED_EVENTS = frozenset({
    # Process spawn / exec
    "os.system",
    "subprocess.Popen",
    "os.exec",
    "os.execv",
    "os.execve",
    "os.execvp",
    "os.execvpe",
    "os.fork",
    "os.forkpty",
    "os.posix_spawn",
    "os.posix_spawnp",
    # Raw sockets (Python emits "socket.__new__" for socket.socket() calls).
    "socket.__new__",
    "socket.bind",
    "socket.connect",
    # Dynamic native loading
    "ctypes.dlopen",
    "ctypes.LoadLibrary",
    "ctypes.cdll.LoadLibrary",
    # FFI / arbitrary memory access
    "ctypes.addressof",
    # The limits of the process are set before this hook, and stay.
    "resource.setrlimit",
    "resource.prlimit",
    # Signals: to other functions, to the server, or to the whole group.
    "os.kill",
    "os.killpg",
    "signal.pthread_kill",
    # Shared memory, which the limit on the data of the process does not
    # count.
    "mmap.__new__",
})


class CapabilityDenied(PermissionError):
    """What the hook raises. The bootstrap ends the interpreter with a code
    of its own when one reaches it, which is how the runner knows that a
    refusal ended the function."""


CapabilityDenied.__module__ = "cs"


def _cs_audit_hook(event, args):
    if event in _CS_BLOCKED_EVENTS:
        raise CapabilityDenied(
            "CS_RUNTIME_CAPABILITY_DENIED: cs-python blocks event %r" % event
        )


sys.addaudithook(_cs_audit_hook)


def _cs_log(level, message):
    """Emit a structured log line on stderr.

    The Go side captures every stderr line as an activation log entry,
    mirroring cs.log.* in cs-js. User code may either call this helper
    explicitly or just print to stderr.
    """
    sys.stderr.write("[%s] %s\n" % (level, message))
    sys.stderr.flush()


# Expose the helper under the bare name "cs_log" so user code can do
# cs_log("info", "hello") without an import. The richer cs.* surface
# (cs.kv, cs.codeq, cs.http) is intentionally absent in v0.1 -- see the
# follow-up issue referenced in wiki/Creating-Functions-Python.md.
import builtins as _b
_b.cs_log = _cs_log
`)

// limitsSource is the first thing the interpreter runs: it puts the limits of
// the function on its own process, where the operating system enforces them
// on everything that runs afterwards.
//
//   - Processor time, on every system: a function that keeps several threads
//     busy, or whose interpreter outlives the process that waits for it, is
//     ended by the system.
//   - Memory, on Linux: the data of the process may grow by memoryMB from
//     what the interpreter holds at this point. An allocation beyond it fails,
//     which Python reports as MemoryError. Other systems have no such limit
//     for a process to put on itself, so there the memory of a cs-python
//     function is not limited.
//   - The size of a file it writes, on every system: at most memoryMB. A file
//     in a filesystem kept in memory (/dev/shm, memfd) would otherwise hold
//     memory the data limit does not count. Python then gets EFBIG.
//   - No core file is written, since it would hold the data of the function.
//
// A hard limit cannot be raised again by a process without privileges, and
// the audit hook installed next refuses the attempt. If a limit cannot be
// set the interpreter stops here, before any code of the function ran.
func limitsSource(memoryMB, cpuSeconds int) string {
	return fmt.Sprintf(`import resource as _r, sys as _s
def _cs_limit(res, value):
    hard = _r.getrlimit(res)[1]
    if hard != _r.RLIM_INFINITY and value > hard:
        value = hard
    _r.setrlimit(res, (value, value))
_cs_limit(_r.RLIMIT_CORE, 0)
_cs_limit(_r.RLIMIT_CPU, %d)
_cs_limit(_r.RLIMIT_FSIZE, %d)
if _s.platform.startswith('linux'):
    _cs_limit(_r.RLIMIT_DATA, int(open('/proc/self/statm').read().split()[5]) * _r.getpagesize() + %d)
del _cs_limit, _r, _s
`, cpuSeconds, int64(memoryMB)<<20, int64(memoryMB)<<20)
}
