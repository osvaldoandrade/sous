//go:build unix

package worker

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// process is one process started to run a function.
type process struct {
	cmd    *exec.Cmd
	to     *os.File
	from   *os.File
	reader *bufio.Reader
	stderr *headBuffer
	// exited is closed once the process ended and was collected.
	exited chan struct{}
	// uses counts the invocations the process was given, and hasBundle says
	// it holds the bundle of its function. Both belong to whoever holds the
	// process.
	uses      int
	hasBundle bool
	// function is the function the process has run, once it has.
	function string

	wmu      sync.Mutex
	stopOnce sync.Once
}

// spawn starts a process for functions and waits until it says it is ready.
// At most a few are started at once; the wait for a turn, and for the
// process, ends with ctx.
func (p *Pool) spawn(ctx context.Context) (*process, error) {
	select {
	case p.starting <- struct{}{}:
		defer func() { <-p.starting }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	w, err := startProcess(ctx, p.command)
	if err != nil {
		return nil, err
	}
	if err := w.awaitReady(ctx); err != nil {
		w.stop()
		return nil, fmt.Errorf("worker: %s did not come up as a process for functions (%w): %s", p.command[0], err, strings.TrimSpace(w.stderr.String()))
	}
	return w, nil
}

// startProcess starts command with the two pipes the sides talk over, in a
// group of its own, and collects it once it ends. The process outlives ctx:
// stop ends it.
func startProcess(ctx context.Context, command []string) (*process, error) {
	toChild, to, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	from, fromChild, err := os.Pipe()
	if err != nil {
		_ = toChild.Close()
		_ = to.Close()
		return nil, err
	}
	//nolint:gosec // G204: the command is the pool's own configuration, this program by default; nothing of a function reaches it.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), command[0], command[1:]...)
	cmd.Env = childEnvironment()
	cmd.ExtraFiles = []*os.File{toChild, fromChild} // descriptors 3 and 4
	stderr := &headBuffer{max: 16 << 10}
	cmd.Stderr = stderr
	cmd.WaitDelay = 2 * time.Second
	ownGroup(cmd)
	err = cmd.Start()
	_ = toChild.Close()
	_ = fromChild.Close()
	if err != nil {
		_ = to.Close()
		_ = from.Close()
		return nil, fmt.Errorf("worker: cannot start %s: %w", command[0], err)
	}
	w := &process{cmd: cmd, to: to, from: from, reader: bufio.NewReaderSize(from, 64<<10), stderr: stderr, exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(w.exited)
	}()
	return w, nil
}

// awaitReady waits for the first frame of the process, which says it is
// ready. A process that does not come up in time is given up; so is one that
// the invocation waiting for it cannot wait for any longer.
func (w *process) awaitReady(ctx context.Context) error {
	ready := time.Now().Add(startTimeout)
	if limit, ok := ctx.Deadline(); ok && limit.Before(ready) {
		ready = limit
	}
	_ = w.from.SetReadDeadline(ready)
	kind, _, err := readFrame(w.reader, maxAnswerBytes)
	if err != nil {
		return err
	}
	if kind != frameReady {
		return fmt.Errorf("its first frame was %q", kind)
	}
	_ = w.from.SetReadDeadline(time.Time{})
	return nil
}

// childEnvironment is what a function's process inherits: where programs
// are found, where temporary files go, and nothing of the invoker's
// credentials or settings.
func childEnvironment() []string {
	env := []string{
		EnvMarker + "=1",
		fmt.Sprintf("GOMAXPROCS=%d", processorsPerFunction),
	}
	for _, name := range []string{"PATH", "TMPDIR", "LANG", "LC_ALL", "TZ", "GORACE"} {
		if v, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+v)
		}
	}
	return env
}

func (w *process) alive() bool {
	select {
	case <-w.exited:
		return false
	default:
		return true
	}
}

// gone reports whether w has ended.
func gone(w *process) bool { return !w.alive() }

// stop ends the process and whatever it started, and waits until it is gone.
func (w *process) stop() {
	w.stopOnce.Do(func() {
		// The group goes with its leader. Once the leader is gone and
		// collected its number may belong to another process, so a group
		// is not signalled by it any more; what the leader started ends
		// with it (see the cs-python runner).
		if w.alive() {
			killGroup(w.cmd.Process.Pid)
		}
		_ = w.to.Close()
		<-w.exited
		_ = w.from.Close()
	})
}

func (w *process) send(kind byte, payload []byte) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	return writeFrame(w.to, kind, payload)
}

// verdict says why a process ended without an answer and without having been
// told to.
func (w *process) verdict() string {
	<-w.exited
	state := w.cmd.ProcessState
	stderr := w.stderr.String()
	switch {
	case state != nil && state.ExitCode() == exitMemory, memoryDeath(stderr):
		return StoppedMemory
	case state != nil && state.ExitCode() == exitCPU:
		return StoppedCPU
	case strings.Contains(stderr, "stack overflow"), strings.Contains(stderr, "goroutine stack exceeds"):
		return StoppedStack
	}
	return StoppedCrash
}

// memoryDeath reports whether what a process printed as it died says that the
// operating system refused it memory. The guard in the process ends it long
// before in every ordinary case; this is the Go runtime asking for more than
// the system would give at all.
func memoryDeath(stderr string) bool {
	return strings.Contains(stderr, "out of memory") || strings.Contains(stderr, "cannot allocate memory")
}

// headBuffer keeps the first bytes written to it. What a process says when
// it breaks starts with the reason.
type headBuffer struct {
	mu  sync.Mutex
	max int
	buf bytes.Buffer
}

func (b *headBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if room := b.max - b.buf.Len(); room > 0 {
		b.buf.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

func (b *headBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
