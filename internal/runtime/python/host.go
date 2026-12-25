package python

import "fmt"

// auditHookSource is the Python bootstrap installed into every
// activation tempdir. It registers a sys.addaudithook that denies the
// most obvious capability-escape gadgets: spawning processes, opening
// sockets (a function reaches the network only through cs.http.fetch,
// which the runner serves), loading native code, lifting the limits of
// the process, signalling and shared memory.
//
// IMPORTANT: this is a best-effort gate, not a hermetic sandbox. A
// determined adversary inside the Python interpreter can defeat an
// in-process audit hook through native-module loading or by
// rebinding sys.audit. The host calls of the function are checked on the
// Go side of the bridge, where nothing in the interpreter reaches, and on
// Linux the namespaces of the interpreter keep it from the host. See the
// package doc in runner.go for the threat model caveats and
// wiki/Creating-Functions-Python.md "Capability enforcement".
//
// The script is kept as raw bytes (not //go:embed) to avoid a build-
// time file dependency and to make the gate easy to audit inline.
var auditHookSource = []byte(`# cs-python audit bootstrap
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
    # Sockets (Python emits "socket.__new__" for socket.socket() calls): the
    # network is cs.http.fetch, which the runner serves.
    "socket.__new__",
    "socket.bind",
    "socket.connect",
    # Dynamic native loading
    "ctypes.dlopen",
    "ctypes.LoadLibrary",
    "ctypes.cdll.LoadLibrary",
    # FFI / arbitrary memory access: finding a function of a library, calling
    # one through _ctypes, and reading memory by its address.
    "ctypes.addressof",
    "ctypes.dlsym",
    "ctypes.dlsym/handle",
    "ctypes.call_function",
    "ctypes.cdata",
    "ctypes.string_at",
    "ctypes.wstring_at",
    "ctypes.PyObj_FromPtr",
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

`)

// closeProcSource closes the entries of the interpreter under /proc (its open
// files, its bridge among them, its environment and its memory) to the other
// processes of its user, as the server and the function processes close
// theirs (worker.Protect): it makes the process not dumpable. Only Linux has
// them, and only an interpreter that runs as the user of the server, with
// isolation off, needs it: in namespaces of its own no other interpreter
// sees it. The interpreter runs it after its limits and before the audit
// hook, and stops when it cannot.
//
// The kernel makes a process dumpable again at every exec, so the
// interpreter does it itself, with prctl(PR_SET_DUMPABLE, 0) called through
// _ctypes, the core of ctypes, which a function may import anyway. It does
// not import ctypes, which would leave a library and functions loaded with
// it, ready to call; the audit hook refuses ctypes to the function.
func closeProcSource() string {
	return `import _ctypes as _k, gc as _g
class _I(_k._SimpleCData):
    _type_ = "i"
class _F(_k.CFuncPtr):
    _flags_ = _k.FUNCFLAG_CDECL | _k.FUNCFLAG_USE_ERRNO
    _restype_ = _I
if _F(_k.dlsym(_k.dlopen(None), "prctl"))(4, 0, 0, 0, 0) != 0:
    raise SystemExit("cs-python: the interpreter cannot close its entries under /proc to the other processes of its user: errno %d" % _k.get_errno())
del _k, _I, _F
_g.collect()
del _g
`
}

// closeInheritedSource is the first thing the interpreter runs: it closes
// every descriptor it holds but standard input, output and error and the two
// ends of the bridge. A process that starts another hands it each of its
// descriptors that is not close-on-exec, those that the server's own parent
// left it among them, so without it the interpreter would hold whatever the
// server was started with. It finds the highest one open in /dev/fd, or
// where there is none takes the limit of descriptors of the process, and
// closes every one above the bridge up to it.
func closeInheritedSource() string {
	return fmt.Sprintf(`import os as _o
try:
    _t = max(int(n) for n in _o.listdir('/dev/fd'))
except (OSError, ValueError):
    _t = _o.sysconf('SC_OPEN_MAX')
_o.closerange(%d, _t + 1)
del _o, _t
`, bridgeWriteFD+1)
}

// limitsSource is the first thing the interpreter runs after
// closeInheritedSource: it puts the limits of the function on its own
// process, where the operating system enforces them on everything that runs
// afterwards.
//
//   - Processor time, on every system: a function that keeps several threads
//     busy, or whose interpreter outlives the process that waits for it, is
//     ended by the system.
//   - Memory, on Linux: the data of the process may grow by memoryMB from
//     what the interpreter holds at this point. An allocation beyond it fails,
//     which Python reports as MemoryError. Other systems have no such limit
//     for a process to put on itself, so there the memory of a cs-python
//     function is not limited.
//   - The size of a file it writes, on every system: at most fileBytes, which
//     is the memory of the function, or what its scratch directory may hold
//     when that is less. A file in a filesystem kept in memory (/dev/shm,
//     memfd) would otherwise hold memory the data limit does not count, and
//     one file would pass the quota of the scratch directory by itself.
//     Python then gets EFBIG.
//   - No core file is written, since it would hold the data of the function.
//
// A hard limit cannot be raised again by a process without privileges, and
// the audit hook installed next refuses the attempt. If a limit cannot be
// set the interpreter stops here, before any code of the function ran.
func limitsSource(memoryMB, cpuSeconds int, fileBytes int64) string {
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
`, cpuSeconds, fileBytes, int64(memoryMB)<<20)
}
