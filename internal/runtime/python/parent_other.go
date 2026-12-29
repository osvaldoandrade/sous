//go:build !linux

package python

import (
	"fmt"
	"os/exec"
	"time"
)

// runTiedToParent runs the interpreter, and tells c once it runs. Only Linux
// ends a child with the process that started it; elsewhere the interpreter
// watches for the end of that process itself (parentWatchSource).
func runTiedToParent(cmd *exec.Cmd, c *child) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	c.runs(cmd.Process.Pid)
	return collect(cmd, c)
}

// watchesParent says that the interpreter ends itself when the process that
// started it is gone: this system does not end it.
const watchesParent = true

// parentPoll is how often an interpreter that cannot wait for the end of the
// process that started it looks whether that process is still its parent.
const parentPoll = 500 * time.Millisecond

// parentWatchSource has the interpreter end itself, with exitParentGone, as
// soon as parent, the process that started it, is gone: without it, an
// interpreter that left the group of that process, or whose parent was killed
// alone, would run on until its limit of processor time. It runs after the
// limits and before the audit hook, so before any code of the function.
//
// The system reports the end of a process to a kqueue, where it has one: the
// interpreter asks for the end of parent, and a thread waits until the kqueue
// has it to report. A process that lost its parent gets another, so an
// interpreter whose parent is not parent lost it: it looks as it starts, once
// the kqueue watches, so that the process the kqueue watches is the one that
// started it and no later one of the same number, and the thread looks again
// before it ends the interpreter. Without a kqueue, or once the wait on it
// fails, as when the function closed its descriptor, the thread looks every
// parentPoll.
//
// The interpreter ends with os._exit, which runs no handler of the function
// and which the audit hook does not see: the hook makes no exception for the
// watch that a function could use. If the thread cannot be started the
// interpreter stops here, before any code of the function ran.
//
// What the watch leaves in the process is the thread, the descriptor of the
// kqueue and the module select, and it changes nothing else a function sees.
// The thread is not one of the module threading, so a function that counts
// its threads, or waits for them all, finds its own. It takes no signal: one
// the function waits for interrupts the function, as before. And it waits
// where nothing of the interpreter wakes it, on a descriptor of its own that
// no object of Python closes, and waits there already as the bootstrap goes
// on: on older versions of Python a thread that starts or wakes up while the
// interpreter ends the ordinary way can crash it, and an interpreter that
// ends that way ends as it did.
//
// Like the audit hook, the watch runs in the process of the function, and
// holds as far as the function lets it. Its thread takes its turn as any
// thread of the interpreter does: a function that holds the interpreter in
// one call of native code, such as a pattern match that does not end, or
// that has the interpreter switch threads no more (sys.setswitchinterval),
// runs on until the call returns or its limit of processor time ends it, as
// every such interpreter did before. So does one that finds the thread and
// changes it. One that stops its own process uses no processor time, and
// stays.
func parentWatchSource(parent int) string {
	return fmt.Sprintf(`import _signal as _g, _thread as _t, os as _o, time as _c
def _cs_watch(parent, code, every, getppid=_o.getppid, leave=_o._exit, sleep=_c.sleep):
    fd = wait = None
    try:
        import select as _q
        kq = _q.kqueue()
        try:
            kq.control([_q.kevent(parent, _q.KQ_FILTER_PROC, _q.KQ_EV_ADD | _q.KQ_EV_ONESHOT, _q.KQ_NOTE_EXIT)], 0, 0)
            fd, wait = _o.dup(kq.fileno()), _q.select
        finally:
            kq.close()
    except (ImportError, AttributeError, OSError):
        pass
    if getppid() != parent:
        leave(code)
    up = _t.allocate_lock()
    up.acquire()
    def watch():
        up.release()
        if fd is not None:
            try:
                wait((fd,), (), ())
            except BaseException:
                pass
        while getppid() == parent:
            sleep(every)
        leave(code)
    held = _g.pthread_sigmask(_g.SIG_BLOCK, _g.valid_signals())
    try:
        _t.start_new_thread(watch, ())
    finally:
        _g.pthread_sigmask(_g.SIG_SETMASK, held)
    up.acquire()
_cs_watch(%d, %d, %g)
del _cs_watch, _g, _t, _o, _c
`, parent, exitParentGone, parentPoll.Seconds())
}
