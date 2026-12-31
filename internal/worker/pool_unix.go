//go:build unix

package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	goruntime "runtime"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// Supported reports whether this system can run functions in processes of
// their own.
const Supported = true

const (
	// startTimeout is how long a new process has to say it is ready.
	startTimeout = 15 * time.Second
	// deadlineGrace is how long past its deadline a function's process is
	// left alone. The runtime inside stops the function at the deadline
	// and answers; the invoker ends the process only if that did not
	// happen.
	deadlineGrace = time.Second
	// cancelGrace is how long a process has to answer after it was told
	// that the caller went away.
	cancelGrace = 500 * time.Millisecond
	// processorsPerFunction is how many processors a function's process
	// runs on: one for the function, one for the runtime beside it.
	processorsPerFunction = 2
	// DefaultKeptIdle is how long a process that ran a function waits for
	// the next invocation of it.
	DefaultKeptIdle = time.Minute
	// DefaultMaxUses is how many invocations a process runs at most.
	DefaultMaxUses = 1000
)

// How an invocation came by its process.
const (
	// StartKept: the process ran the same function before.
	StartKept = "kept"
	// StartSpare: a fresh process was ready.
	StartSpare = "spare"
	// StartOnDemand: a fresh process had to be started for it.
	StartOnDemand = "on_demand"
)

// Why an invocation ended without an answer from its process.
const (
	StoppedTimeout  = "timeout"
	StoppedCanceled = "canceled"
	StoppedMemory   = "memory"
	StoppedCPU      = "cpu"
	StoppedStack    = "stack"
	StoppedCrash    = "crash"
)

// Config is what a Pool needs.
type Config struct {
	// Command starts a process that calls RunIfChild. Empty means this
	// program.
	Command []string
	// Spare is how many fresh processes are kept ready, at most, for
	// invocations of functions that have none of their own waiting. The
	// pool keeps as many as invocations took fresh processes in the busiest
	// second of the last KeptIdle, between SpareMin and Spare.
	Spare int
	// SpareMin is how many fresh processes are kept ready however few were
	// taken lately. It is at most Spare.
	SpareMin int
	// Keep is how many processes that ran a function are kept, in all, for
	// the next invocation of the same version of that function. Zero keeps
	// none: every invocation then runs in a process nothing ran in before.
	Keep int
	// KeptIdle is how long a kept process waits before it is ended. Zero
	// means DefaultKeptIdle.
	KeptIdle time.Duration
	// MaxUses is how many invocations a process runs before it is ended.
	// Zero means DefaultMaxUses.
	MaxUses int
	// KV and CodeQ are what the functions reach through cs.kv and cs.codeq.
	KV    runtime.KVProvider
	CodeQ runtime.CodeQProvider
	// Cadence records the heartbeats of the activities functions run
	// (cs.cadence.heartbeat). Nil makes a heartbeat fail.
	Cadence runtime.CadenceProvider
	// Workflows serves the calls of functions to the workflow API of Cadence
	// (cs.cadence.startWorkflow and the calls beside it), for the tenant of
	// the invocation a process runs, on the domains of that tenant alone.
	// Nil makes such a call fail with CS_CADENCE_UNAVAILABLE.
	Workflows runtime.CadenceWorkflows
	// Invoker runs the functions that functions call (cs.invoke), for the
	// invocation the process runs. Nil makes such a call fail with
	// CS_INVOKER_UNAVAILABLE.
	Invoker runtime.FunctionInvoker

	MaxResultBytes int
	MaxErrorBytes  int
	MaxLogBytes    int
	// CodeCacheBytes bounds the memory each process keeps the compiled code
	// of its function in, for its next invocations (runtime.CodeCache).
	// Zero means runtime.DefaultCodeCacheBytes.
	CodeCacheBytes int64
	// AllowPrivateHosts lets functions reach private addresses. For tests.
	AllowPrivateHosts bool
	// IsolatePython runs each cs-python interpreter in namespaces of its
	// own (runtime.Wiring.IsolatePython).
	IsolatePython bool
	// PythonScratchMB is how many megabytes the scratch directory of each
	// cs-python interpreter may hold besides the files of its bundle
	// (runtime.Wiring.PythonScratchMB). Zero means
	// runtime.DefaultPythonScratchMB.
	PythonScratchMB int
	// ParentActivationHosts are the hosts that the requests of functions
	// may carry X-CS-Parent-Activation to: those of the installation's
	// gateway (see observability.WithParentHosts).
	ParentActivationHosts []string

	Logger *observability.Logger
	// Started is told how every invocation came by its process: StartKept,
	// StartSpare or StartOnDemand.
	Started func(how string)
	// Stopped is told of every invocation that ended without an answer
	// from its process, and why.
	Stopped func(reason string)

	// now is the clock the pool counts by: the fresh processes taken in each
	// second, and how long a kept process has waited. Nil means time.Now. A
	// test sets it, so that the time its processes take to start does not
	// pass for the pool.
	now func() time.Time
}

// Job is one invocation.
type Job struct {
	// Function names the version of the function that Bundle is, apart from
	// every other: a process that ran one job runs another only if this is
	// the same. Jobs that leave it empty never share a process.
	Function string
	Bundle   []byte
	Request  domain.InvocationRequest
	// Env holds the secrets of the version.
	Env map[string]string
	// Egress is the tenant's policy for outbound requests; nil for none.
	Egress *egress.Policy
	// Capabilities are what the function may ask of the platform, from the
	// manifest of the bundle the invoker resolved. The invoker checks every
	// call of the process against them, as the host in the process does.
	Capabilities domain.ManifestCapabilities
	MemoryMB     int
	// Deadline is when the function must have answered.
	Deadline time.Time
	// Trace is the W3C trace context of the invocation (traceparent,
	// tracestate), which the requests of the function to the installation's
	// gateway carry; nil when the invocation is not traced.
	Trace map[string]string
	// Log, when set, is handed each line the function logs as the invoker
	// takes it from the process, while the function runs: the lines of the
	// outcome, in their order. It must not wait.
	Log func(line string)
}

// Pool runs invocations in processes of their own.
type Pool struct {
	cfg     Config
	command []string
	spares  chan *process
	kick    chan struct{}
	// starting bounds how many processes are being started at once.
	starting chan struct{}
	// sizer says how many spare processes to keep ready.
	sizer *spareSizer
	// now is the clock of the pool (Config.now).
	now       func() time.Time
	closed    chan struct{}
	closeOnce sync.Once
	helpers   sync.WaitGroup

	// kept holds the processes that ran a function and wait for its next
	// invocation.
	kept *keptCache
}

// New starts a pool and its spare processes.
func New(cfg Config) (*Pool, error) {
	if IsChild() {
		return nil, errors.New("worker: a process that runs a function cannot start others")
	}
	command := cfg.Command
	if len(command) == 0 {
		self, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("worker: cannot find this program: %w", err)
		}
		command = []string{self}
	}
	now := cfg.now
	if now == nil {
		now = time.Now
	}
	p := &Pool{
		cfg:      cfg,
		command:  command,
		spares:   make(chan *process, max(0, cfg.Spare)),
		kick:     make(chan struct{}, 1),
		starting: make(chan struct{}, max(2, goruntime.NumCPU())),
		closed:   make(chan struct{}),
		now:      now,
		kept:     newKeptCache(cfg.Keep, now),
	}
	if p.cfg.KeptIdle <= 0 {
		p.cfg.KeptIdle = DefaultKeptIdle
	}
	if p.cfg.MaxUses <= 0 {
		p.cfg.MaxUses = DefaultMaxUses
	}
	p.sizer = newSpareSizer(cfg.SpareMin, cfg.Spare, p.cfg.KeptIdle)
	// The first one is started here, so that a program that cannot be
	// started as a function's process fails now and not at the first
	// invocation.
	first, err := p.spawn(context.Background())
	if err != nil {
		return nil, err
	}
	if !p.offer(first) {
		first.stop()
	}
	p.helpers.Add(2)
	go p.fill()
	go p.retire()
	p.refill()
	return p, nil
}

// Close ends the processes that wait for work. Invocations in progress
// finish, and their processes end with them.
func (p *Pool) Close() {
	p.closeOnce.Do(func() { close(p.closed) })
	p.helpers.Wait()
	for {
		select {
		case w := <-p.spares:
			w.stop()
			continue
		default:
		}
		break
	}
	// A process put aside from now on is ended instead.
	for _, w := range p.kept.close() {
		w.stop()
	}
}

// takeKept returns a process that ran this function before and waits for
// more of it, or nil.
func (p *Pool) takeKept(function string) *process {
	if function == "" {
		return nil
	}
	for {
		w := p.kept.take(function)
		if w == nil || w.alive() {
			return w
		}
		w.stop()
	}
}

// keep puts a process that answered aside for the next invocation of the
// function it ran. It ends the process instead when it has run its share,
// and the one that waited longest when there are too many.
func (p *Pool) keep(function string, w *process) {
	if function == "" || p.cfg.Keep <= 0 || w.uses >= p.cfg.MaxUses || !w.alive() {
		w.stop()
		return
	}
	evicted, ok := p.kept.put(function, w)
	if !ok {
		// The pool was closed.
		w.stop()
		return
	}
	if evicted != nil {
		evicted.stop()
	}
}

// retire ends the kept processes that nothing came for, and the spare ones
// beyond those the pool wants ready now.
func (p *Pool) retire() {
	defer p.helpers.Done()
	ticker := time.NewTicker(max(p.cfg.KeptIdle/4, 10*time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-p.closed:
			return
		case <-ticker.C:
		}
		for _, w := range p.kept.retire(p.now().Add(-p.cfg.KeptIdle), gone) {
			w.stop()
		}
		p.trimSpares()
	}
}

// trimSpares ends spare processes until no more wait than the pool wants
// ready.
func (p *Pool) trimSpares() {
	for len(p.spares) > p.sizer.want(p.now()) {
		select {
		case w := <-p.spares:
			w.stop()
		default:
			return
		}
	}
}

func (p *Pool) refill() {
	select {
	case p.kick <- struct{}{}:
	default:
	}
}

func (p *Pool) offer(w *process) bool {
	select {
	case p.spares <- w:
		return true
	default:
		return false
	}
}

// fill starts spare processes until as many wait as the pool wants ready.
func (p *Pool) fill() {
	defer p.helpers.Done()
	for {
		select {
		case <-p.closed:
			return
		case <-p.kick:
		}
		for len(p.spares) < p.sizer.want(p.now()) {
			select {
			case <-p.closed:
				return
			default:
			}
			w, err := p.spawn(context.Background())
			if err != nil {
				p.warn(context.Background(), "cannot start a process for functions: "+err.Error())
				select {
				case <-p.closed:
					return
				case <-time.After(time.Second):
				}
				continue
			}
			if !p.offer(w) {
				w.stop()
			}
		}
	}
}

// giveBack returns a process that an invocation took and did not use.
func (p *Pool) giveBack(w *process, how string) {
	if how == StartKept {
		w.uses-- // keep counts the uses; this was none
		p.keep(w.function, w)
		return
	}
	if !p.offer(w) {
		w.stop()
	}
}

// take returns a process for an invocation of the function: one that ran it
// before, a fresh one that was ready, or a fresh one started now.
func (p *Pool) take(ctx context.Context, function string) (w *process, how string, err error) {
	if w := p.takeKept(function); w != nil {
		return w, StartKept, nil
	}
	// The invocation needs a fresh process: the spares follow how many did
	// lately.
	p.sizer.took(p.now())
	for {
		select {
		case w := <-p.spares:
			p.refill()
			if w.alive() {
				return w, StartSpare, nil
			}
			w.stop()
		default:
			p.refill()
			w, err := p.spawn(ctx)
			return w, StartOnDemand, err
		}
	}
}

func (p *Pool) warn(ctx context.Context, msg string) {
	if p.cfg.Logger != nil {
		p.cfg.Logger.Warn(ctx, msg)
	}
}
