package python

import (
	"context"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// drainTimeout is how long the runner waits, once the interpreter ended, for
// what is left on the bridge. Only a process the interpreter left behind,
// holding its end, makes it wait that long.
const drainTimeout = 2 * time.Second

// ending is how a request to the interpreter ended.
type ending struct {
	// session is the bridge of the request, with its answer when the
	// interpreter sent one.
	session *session
	// broken is the bridge the interpreter broke, for which the runner
	// ended it; it wraps errBroken.
	broken error
	// err is what running the interpreter returned, as exec.Cmd.Wait
	// returns, or an error that wraps ErrIsolationUnavailable when it could
	// not start; nil while it runs.
	err error
}

// interp is one interpreter process, from its start to its end: its place,
// its bridge, the limits it runs under, and what it said of itself. It serves
// one request at a time, for whoever holds it.
type interp struct {
	// key is what the interpreter may serve once kept (keyOf).
	key    string
	where  place
	br     *bridge
	frames *frameReader
	run    *interpreterRun
	// stdout and stderr take what it writes on its descriptors 1 and 2.
	stdout, stderr *streamLog
	// kill ends it; exited is closed once it ended and was collected, and
	// err is then what running it returned.
	kill   context.CancelFunc
	exited chan struct{}
	err    error
	// ready says it loaded function.py and serves requests; sent counts the
	// requests sent to it; used is the processor time it said, in its last
	// answer, it had used, in seconds.
	ready bool
	sent  uint64
	used  float64
}

// startInterpreter starts the interpreter of run in where, which holds the
// scratch of the bundle, and owns where from then on. The interpreter
// outlives ctx: stop ends it.
func startInterpreter(ctx context.Context, python3 string, where place, run *interpreterRun) (*interp, error) {
	br, err := openBridge()
	if err != nil {
		return nil, err
	}
	cmdCtx, kill := context.WithCancel(context.WithoutCancel(ctx))
	p := &interp{
		where: where, br: br, frames: newFrameReader(br.runnerReads, maxFrameBytes), run: run,
		stdout: newStreamLog(nil), stderr: newStreamLog(run.stderrTail),
		kill: kill, exited: make(chan struct{}),
	}
	run.cmd = interpreter(cmdCtx, python3, where.workDir(), run, p.stdout, p.stderr, br.interpreterFiles())
	// The interpreter ends with the process that started it, even if it left
	// that process's group: run holds the thread that starts it for as long
	// as it lives.
	go func() {
		defer close(p.exited)
		p.err = where.run(run.cmd, br.started)
	}()
	return p, nil
}

// alive reports whether the interpreter still runs.
func (p *interp) alive() bool {
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// stop ends the interpreter, if it still runs, waits until it is gone, and
// removes what it left behind.
func (p *interp) stop() {
	p.kill()
	<-p.exited
	p.br.close()
	p.where.remove()
}

// call sends the interpreter request, a document of runtime.EncodeRequest,
// once it is ready, and serves its bridge with h: until it answered, when keep
// says the runner keeps it for the next request, or until it ended. It ends
// the interpreter at the end of runCtx, and when it breaks its bridge. What it
// writes on its standard output and standard error meanwhile goes to the log
// of h.
func (p *interp) call(runCtx context.Context, h *rt.Host, request []byte, keep bool) (*ending, error) {
	// A host call in progress ends with the request.
	callCtx, endCalls := context.WithCancel(runCtx)
	defer endCalls()
	p.sent++
	s, err := newSession(callCtx, h, p.frames, p.br.runnerWrites, request, p.sent, keep)
	if err != nil {
		return nil, err
	}
	if p.ready {
		// What it wrote on its standard error before is no reason this
		// request fails.
		p.stderr.forget()
	}
	p.stdout.attach(func(line string) { h.Log(rt.LogInfo, line) })
	p.stderr.attach(func(line string) { h.Log(rt.LogError, line) })
	if p.ready {
		s.begin()
	}
	end := &ending{session: s}
	served := make(chan error, 1)
	go func() { served <- s.serve() }()
	select {
	case err := <-served:
		if err == nil && keep && s.answered() {
			// It answered and waits for the next request.
			p.ready = true
			p.used = s.ending.Used
			p.stdout.detach()
			p.stderr.detach()
			return end, nil
		}
		end.broken = err
		if err != nil {
			p.kill()
		}
		served = nil
		select {
		case <-p.exited:
		case <-runCtx.Done():
			p.kill()
			<-p.exited
		}
	case <-p.exited:
	case <-runCtx.Done():
		p.kill()
		<-p.exited
	}
	endCalls()
	if served != nil {
		end.broken = p.drain(served)
	}
	p.stdout.detach()
	p.stderr.detach()
	end.err = p.err
	return end, nil
}

// drain waits, once the interpreter ended, for its session to read what it
// sent before; a process it left behind with its end of the bridge does not
// hold the runner. It returns what serving the session returned.
func (p *interp) drain(served <-chan error) error {
	p.br.started()
	drained := time.NewTimer(drainTimeout)
	defer drained.Stop()
	select {
	case err := <-served:
		return err
	case <-drained.C:
		p.br.close()
		return <-served
	}
}
