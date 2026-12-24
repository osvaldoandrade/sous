package python

import (
	"errors"
	"sync"
	"time"
)

// cpuClock reads the processor time the process pid has used, that of all its
// threads, in user and in system mode. Its caller makes sure that pid names
// the process it means for as long as the read lasts (child.measure).
type cpuClock func(pid int) (time.Duration, error)

// cpuMeter is how the runner measures the processor time of interpreters:
// with a clock, and with a way to wait for the end of a process that leaves it
// uncollected, without which its number could be another's as the clock is
// read. One without either measures nothing, as a nil *cpuMeter does.
type cpuMeter struct {
	clock    cpuClock
	awaitEnd func(pid int) error
}

// complete reports whether m can measure: it has both its clock and its way
// to wait.
func (m *cpuMeter) complete() bool {
	return m != nil && m.clock != nil && m.awaitEnd != nil
}

// errNoMeter is a read of the processor time of an interpreter that nothing
// measures.
var errNoMeter = errors.New("nothing measures the interpreter")

// errChildGone is a read of the processor time of an interpreter whose
// process number may no longer be its own.
var errChildGone = errors.New("the interpreter ended")

// child is the process of an interpreter, and the right to use its number.
//
// The system keeps the number of a process that ended for its parent, until
// the parent collects it; from then on another process may get it. So the
// number is the interpreter's from its start until the runner collects it,
// and child holds the one back while the other is in use: a read of the
// processor time holds mu for as long as it lasts, and reap takes the number
// away, under mu, before it collects the process. A read that found the
// number ends before that, and one that comes later finds none.
//
// This holds because nothing but reap collects the interpreter: the program
// waits for no process but by exec.Cmd, and does not ignore SIGCHLD, which
// would have the system collect its children by itself.
//
// A nil *child is a process nobody measures.
type child struct {
	// started, when set, is called once the process runs.
	started func()
	// meter measures the process. It is set before the process starts, and
	// nil where nothing measures it.
	meter *cpuMeter
	// up is closed once the process runs.
	up chan struct{}

	mu sync.RWMutex
	// pid is the number of the process while it is its own, and 0 before
	// and after.
	pid int
}

// newChild is the child of a process about to start. started, when it is not
// nil, is called once it runs.
func newChild(started func()) *child {
	return &child{started: started, up: make(chan struct{})}
}

// runs says that the process runs, as pid. It is called once, by what
// started the process, which calls reap after it.
func (c *child) runs(pid int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.pid = pid
	c.mu.Unlock()
	close(c.up)
	if c.started != nil {
		c.started()
	}
}

// measure reads the processor time of the process with clock. It waits for
// the process to run, or for ended, which is closed when it never will. It
// fails with errChildGone, and does not call clock, once the process number
// may be another's, and with errNoMeter without a clock.
func (c *child) measure(ended <-chan struct{}, clock cpuClock) (time.Duration, error) {
	if c == nil || clock == nil {
		return 0, errNoMeter
	}
	select {
	case <-c.up:
	case <-ended:
		return 0, errChildGone
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.pid == 0 {
		return 0, errChildGone
	}
	return clock(c.pid)
}

// letGo takes the number of the process away. It returns once no read uses
// it.
func (c *child) letGo() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.pid = 0
	c.mu.Unlock()
}

// reap waits for the process to end and collects it. awaitEnd returns when
// the process ended, and leaves it uncollected; collect waits for it and
// collects it, as exec.Cmd.Wait does. When awaitEnd fails, or returns early,
// the process is not measured any more, and collect waits for its end.
func (c *child) reap(awaitEnd, collect func() error) error {
	_ = awaitEnd()
	c.letGo()
	return collect()
}
