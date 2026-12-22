package python

import (
	"context"
	"io"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// drainTimeout is how long the runner waits, once the interpreter ended, for
// what is left on the bridge. Only a process the interpreter left behind,
// holding its end, makes it wait that long.
const drainTimeout = 2 * time.Second

// ending is how a run of the interpreter ended.
type ending struct {
	// session is the bridge of the run, with the answer of the request when
	// the interpreter sent one.
	session *session
	// broken is the bridge the interpreter broke, for which the runner
	// ended it; it wraps errBroken.
	broken error
	// err is what running the interpreter returned, as exec.Cmd.Wait
	// returns, or an error that wraps ErrIsolationUnavailable when it could
	// not start.
	err error
}

// interpret runs the interpreter of run in where for request, a document of
// runtime.EncodeRequest, serving its bridge with h, until it ends: when it
// answered, at the end of runCtx, or when it breaks its bridge. What it
// writes on its standard output and standard error goes to the log of h.
func (r *Runner) interpret(runCtx context.Context, h *rt.Host, python3 string, where place, run *interpreterRun, request []byte) (*ending, error) {
	br, err := openBridge()
	if err != nil {
		return nil, err
	}
	defer br.close()
	// A host call in progress ends with the interpreter.
	callCtx, endCalls := context.WithCancel(runCtx)
	defer endCalls()
	s, err := newSession(callCtx, h, newFrameReader(br.runnerReads, maxFrameBytes), br.runnerWrites, request, 1, false)
	if err != nil {
		return nil, err
	}
	// The interpreter ends at the end of runCtx, and when it breaks its
	// bridge.
	cmdCtx, kill := context.WithCancel(runCtx)
	defer kill()
	stdout := &lineWriter{log: func(line string) { h.Log(rt.LogInfo, line) }}
	stderr := &lineWriter{log: func(line string) { h.Log(rt.LogError, line) }}
	run.cmd = interpreter(cmdCtx, python3, where.workDir(), run, stdout, io.MultiWriter(stderr, run.stderrTail), br.interpreterFiles())

	end := &ending{session: s}
	served := make(chan struct{})
	go func() {
		defer close(served)
		if err := s.serve(); err != nil {
			end.broken = err
			kill()
		}
	}()
	// The interpreter ends with the process that started it, even if it left
	// that process's group.
	end.err = where.run(run.cmd, br.started)
	stdout.flush()
	stderr.flush()
	endCalls()
	// What the interpreter sent before it ended is read; a process it left
	// behind with its end of the bridge does not hold the runner.
	br.started()
	drained := time.NewTimer(drainTimeout)
	defer drained.Stop()
	select {
	case <-served:
	case <-drained.C:
		br.close()
		<-served
	}
	return end, nil
}
