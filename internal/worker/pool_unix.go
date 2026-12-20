//go:build unix

package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	goruntime "runtime"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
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
	// Spare is how many fresh processes are kept ready for invocations of
	// functions that have none of their own waiting.
	Spare int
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

	MaxResultBytes int
	MaxErrorBytes  int
	MaxLogBytes    int
	// AllowPrivateHosts lets functions reach private addresses. For tests.
	AllowPrivateHosts bool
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
	Egress   *egress.Policy
	MemoryMB int
	// Deadline is when the function must have answered.
	Deadline time.Time
}

// Pool runs invocations in processes of their own.
type Pool struct {
	cfg     Config
	command []string
	spares  chan *process
	kick    chan struct{}
	// starting bounds how many processes are being started at once.
	starting  chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
	helpers   sync.WaitGroup

	// kept holds the processes that ran a function and wait for its next
	// invocation, by Job.Function, the last one used first.
	mu    sync.Mutex
	kept  map[string][]*process
	count int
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
	p := &Pool{
		cfg:      cfg,
		command:  command,
		spares:   make(chan *process, max(0, cfg.Spare)),
		kick:     make(chan struct{}, 1),
		starting: make(chan struct{}, max(2, goruntime.NumCPU())),
		closed:   make(chan struct{}),
		kept:     map[string][]*process{},
	}
	if p.cfg.KeptIdle <= 0 {
		p.cfg.KeptIdle = DefaultKeptIdle
	}
	if p.cfg.MaxUses <= 0 {
		p.cfg.MaxUses = DefaultMaxUses
	}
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
	p.mu.Lock()
	waiting := p.kept
	p.kept, p.count = map[string][]*process{}, 0
	p.mu.Unlock()
	for _, list := range waiting {
		for _, w := range list {
			w.stop()
		}
	}
}

func (p *Pool) isClosed() bool {
	select {
	case <-p.closed:
		return true
	default:
		return false
	}
}

// takeKept returns a process that ran this function before and waits for
// more of it, or nil.
func (p *Pool) takeKept(function string) *process {
	if function == "" {
		return nil
	}
	for {
		p.mu.Lock()
		list := p.kept[function]
		if len(list) == 0 {
			p.mu.Unlock()
			return nil
		}
		w := list[len(list)-1]
		if len(list) == 1 {
			delete(p.kept, function)
		} else {
			p.kept[function] = list[:len(list)-1]
		}
		p.count--
		p.mu.Unlock()
		if w.alive() {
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
	w.idleSince = time.Now()
	var evicted *process
	p.mu.Lock()
	// Under the lock, so that Close, which empties the list under it, either
	// finds this process there or keeps it from being put there.
	if p.isClosed() {
		p.mu.Unlock()
		w.stop()
		return
	}
	if p.count >= p.cfg.Keep {
		evicted = p.oldestLocked()
	}
	p.kept[function] = append(p.kept[function], w)
	p.count++
	p.mu.Unlock()
	if evicted != nil {
		evicted.stop()
	}
}

// oldestLocked removes and returns the kept process that has waited longest.
func (p *Pool) oldestLocked() *process {
	var oldest *process
	var where string
	var index int
	for function, list := range p.kept {
		for i, w := range list {
			if oldest == nil || w.idleSince.Before(oldest.idleSince) {
				oldest, where, index = w, function, i
			}
		}
	}
	if oldest == nil {
		return nil
	}
	list := p.kept[where]
	list = append(list[:index:index], list[index+1:]...)
	if len(list) == 0 {
		delete(p.kept, where)
	} else {
		p.kept[where] = list
	}
	p.count--
	return oldest
}

// retire ends the kept processes that nothing came for.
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
		cutoff := time.Now().Add(-p.cfg.KeptIdle)
		var idle []*process
		p.mu.Lock()
		for function, list := range p.kept {
			staying := list[:0:0]
			for _, w := range list {
				if w.idleSince.Before(cutoff) || !w.alive() {
					idle = append(idle, w)
				} else {
					staying = append(staying, w)
				}
			}
			p.count -= len(list) - len(staying)
			if len(staying) == 0 {
				delete(p.kept, function)
			} else {
				p.kept[function] = staying
			}
		}
		p.mu.Unlock()
		for _, w := range idle {
			w.stop()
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

// fill keeps the spare processes at their number.
func (p *Pool) fill() {
	defer p.helpers.Done()
	for {
		select {
		case <-p.closed:
			return
		case <-p.kick:
		}
		for len(p.spares) < cap(p.spares) {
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
	// it holds the bundle of its function. idleSince is when it was last
	// put aside. All three belong to whoever holds the process.
	uses      int
	hasBundle bool
	idleSince time.Time
	// function is the function the process has run, once it has.
	function string

	wmu      sync.Mutex
	stopOnce sync.Once
}

func (p *Pool) spawn(ctx context.Context) (*process, error) {
	select {
	case p.starting <- struct{}{}:
		defer func() { <-p.starting }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	toChild, to, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	from, fromChild, err := os.Pipe()
	if err != nil {
		toChild.Close()
		to.Close()
		return nil, err
	}
	cmd := exec.Command(p.command[0], p.command[1:]...)
	cmd.Env = childEnvironment()
	cmd.ExtraFiles = []*os.File{toChild, fromChild} // descriptors 3 and 4
	stderr := &headBuffer{max: 16 << 10}
	cmd.Stderr = stderr
	cmd.WaitDelay = 2 * time.Second
	ownGroup(cmd)
	err = cmd.Start()
	toChild.Close()
	fromChild.Close()
	if err != nil {
		to.Close()
		from.Close()
		return nil, fmt.Errorf("worker: cannot start %s: %w", p.command[0], err)
	}
	w := &process{cmd: cmd, to: to, from: from, reader: bufio.NewReaderSize(from, 64<<10), stderr: stderr, exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(w.exited)
	}()
	// A process that does not come up in time is given up; so is one that
	// the invocation waiting for it cannot wait for any longer.
	ready := time.Now().Add(startTimeout)
	if limit, ok := ctx.Deadline(); ok && limit.Before(ready) {
		ready = limit
	}
	_ = from.SetReadDeadline(ready)
	kind, _, err := readFrame(w.reader, maxAnswerBytes)
	if err != nil || kind != frameReady {
		w.stop()
		return nil, fmt.Errorf("worker: %s did not come up as a process for functions (%v): %s", p.command[0], err, strings.TrimSpace(stderr.String()))
	}
	_ = from.SetReadDeadline(time.Time{})
	return w, nil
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

// served is how the conversation with a process ended.
type served struct {
	// output is the outcome the process sent; nil when it ended without.
	output *runtime.ExecutionOutput
	logs   []string
	// truncated says the log was cut at its limit here.
	truncated bool
	err       error
}

// Execute runs one invocation in a process of its own and returns its
// outcome. An error means the invocation could not be given to a process;
// the function did not run then.
//
// When ctx ends because its deadline passed, or the job's deadline passes
// without an answer, the outcome is a timeout. When ctx is canceled, the
// function is stopped and the outcome says so.
func (p *Pool) Execute(ctx context.Context, job Job) (runtime.ExecutionOutput, error) {
	run := runMessage{
		Request:           job.Request,
		Env:               job.Env,
		Egress:            job.Egress,
		MemoryMB:          job.MemoryMB,
		MaxResultBytes:    p.cfg.MaxResultBytes,
		MaxErrorBytes:     p.cfg.MaxErrorBytes,
		MaxLogBytes:       p.cfg.MaxLogBytes,
		AllowPrivateHosts: p.cfg.AllowPrivateHosts,
		ParentHosts:       p.cfg.ParentActivationHosts,
	}
	// A process that waited may have died since. One that does not take
	// the invocation ran nothing, so another gets it.
	var w *process
	for attempt := 1; ; attempt++ {
		var how string
		var err error
		// Starting a process is given until the deadline of the invocation.
		takeCtx, endTake := context.WithDeadline(ctx, job.Deadline)
		w, how, err = p.take(takeCtx, job.Function)
		endTake()
		if err != nil {
			if time.Now().After(job.Deadline) {
				// The deadline passed while a process was started. The
				// function did not run, and must not: its caller is gone.
				return stopped(StoppedTimeout, job, 0), nil
			}
			return runtime.ExecutionOutput{}, fmt.Errorf("worker: no process for the invocation: %w", err)
		}
		if time.Now().After(job.Deadline) {
			p.giveBack(w, how)
			return stopped(StoppedTimeout, job, 0), nil
		}
		// Two processors for as long as the function may still run, and a
		// little: the timeout ends the function long before, unless
		// something is wrong.
		run.CPUSeconds = processorsPerFunction*int(math.Ceil(time.Until(job.Deadline).Seconds())) + 2
		run.BundleFollows = !w.hasBundle
		header, err := json.Marshal(run)
		if err != nil {
			w.stop()
			return runtime.ExecutionOutput{}, fmt.Errorf("worker: %w", err)
		}
		if err = w.send(frameRun, header); err == nil && run.BundleFollows {
			err = w.send(frameBundle, job.Bundle)
		}
		if err == nil {
			w.hasBundle = true
			w.function = job.Function
			w.uses++
			if p.cfg.Started != nil {
				p.cfg.Started(how)
			}
			break
		}
		w.stop()
		if attempt == 3 {
			return runtime.ExecutionOutput{}, fmt.Errorf("worker: the process did not take the invocation: %w", err)
		}
	}
	// The process is kept only if it answers, which is decided below.
	// Whatever else happens, it ends.
	answered := false
	defer func() {
		if !answered {
			w.stop()
		}
	}()
	start := time.Now()

	// What the function asks of the platform ends with the invocation at
	// the latest.
	callCtx, endCalls := context.WithDeadline(ctx, job.Deadline.Add(deadlineGrace))
	defer endCalls()
	done := make(chan served, 1)
	go func() { done <- p.serve(callCtx, w, job) }()

	deadline := time.NewTimer(max(time.Until(job.Deadline), 0) + deadlineGrace)
	defer deadline.Stop()

	var end served
	ended := false // the conversation with the process is over
	reason := ""
	select {
	case end = <-done:
		ended = true
	case <-deadline.C:
		reason = StoppedTimeout
	case <-ctx.Done():
		if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
			reason = StoppedTimeout
			break
		}
		// The caller went away. The runtime stops the function and
		// answers with what it has; a process that does not is ended.
		reason = StoppedCanceled
		_ = w.send(frameCancel, nil)
		select {
		case end = <-done:
			ended = true
			if end.output != nil {
				reason = ""
			}
		case <-time.After(cancelGrace):
		}
	}
	if reason != "" || end.output == nil {
		// The process is ended, if it has not ended by itself, and what it
		// logged until then is collected. A call of the function that the
		// platform is still serving ends now too.
		w.stop()
		endCalls()
		if !ended {
			end = <-done
		}
	}
	if end.output != nil && reason == "" {
		out := *end.output
		if len(out.Logs) == 0 {
			out.Logs = end.logs
		}
		out.Truncated = out.Truncated || end.truncated
		// A function that reached an outcome of its own, be it a failure,
		// leaves its process fit for another run. One that was stopped at
		// its deadline or by its caller does not: the runtime interrupted
		// it wherever it was. The runtime set the type where it detected
		// the condition, never from the text of an error.
		if out.Status == "success" || (out.Error != nil && out.Error.Type != runtime.ErrorTypeTimeout && out.Error.Type != runtime.ErrorTypeCanceled && out.Error.Type != runtime.ErrorTypeRuntimePanic) {
			answered = true
			p.keep(job.Function, w)
		}
		return out, nil
	}
	if reason == "" {
		reason = w.verdict()
	}
	if p.cfg.Stopped != nil {
		p.cfg.Stopped(reason)
	}
	out := stopped(reason, job, run.CPUSeconds)
	out.Logs = end.logs
	out.Truncated = end.truncated
	out.DurationMS = time.Since(start).Milliseconds()
	if reason == StoppedCrash {
		// What the process printed may hold what the function had, its
		// secrets among it.
		p.warn(ctx, fmt.Sprintf("the process of a function ended unexpectedly tenant=%s activation_id=%s state=%v: %s",
			job.Request.Tenant, job.Request.ActivationID, w.cmd.ProcessState, runtime.Redact(strings.TrimSpace(w.stderr.String()), job.Env)))
	}
	return out, nil
}

// serve talks to the process until it sends its outcome or ends.
func (p *Pool) serve(ctx context.Context, w *process, job Job) (end served) {
	defer func() {
		if rec := recover(); rec != nil {
			end.err = fmt.Errorf("worker: serving the process failed: %v", rec)
		}
	}()
	logBytes := 0
	for {
		kind, payload, err := readFrame(w.reader, maxAnswerBytes)
		if err != nil {
			end.err = err
			return end
		}
		switch kind {
		case frameLog:
			// The runtime in the process keeps to the limit already. This
			// side does not rely on it.
			// An empty line costs a byte, or lines of nothing would be
			// kept without end.
			cost := max(len(payload), 1)
			if limit := p.cfg.MaxLogBytes; limit > 0 && logBytes+cost > limit {
				end.truncated = true
				continue
			}
			logBytes += cost
			end.logs = append(end.logs, string(payload))
		case frameCall:
			var call callMessage
			if err := json.Unmarshal(payload, &call); err != nil {
				end.err = err
				return end
			}
			reply, err := json.Marshal(p.answer(ctx, job.Request.Tenant, call))
			if err == nil {
				err = w.send(frameReply, reply)
			}
			if err != nil {
				end.err = err
				return end
			}
		case frameDone:
			var msg doneMessage
			if err := json.Unmarshal(payload, &msg); err != nil {
				end.err = err
				return end
			}
			end.output = &msg.Output
			return end
		default:
			end.err = fmt.Errorf("worker: unexpected frame %q", kind)
			return end
		}
	}
}

// answer does for the function what it asked of the platform. The tenant is
// the one of the invocation, whatever the process says.
func (p *Pool) answer(ctx context.Context, tenant string, call callMessage) (reply replyMessage) {
	defer func() {
		if rec := recover(); rec != nil {
			p.warn(ctx, fmt.Sprintf("serving %s for a function failed: %v", call.Op, rec))
			reply = replyMessage{ID: call.ID, Failed: true, Error: "the platform failed to serve the call"}
		}
	}()
	reply.ID = call.ID
	var err error
	switch call.Op {
	case opKVGet:
		reply.Value, err = p.cfg.KV.Get(ctx, tenant, call.Key)
	case opKVSet:
		err = p.cfg.KV.Set(ctx, tenant, call.Key, call.Value, call.TTL)
	case opKVDel:
		err = p.cfg.KV.Del(ctx, tenant, call.Key)
	case opCodeQPublish:
		err = p.cfg.CodeQ.Publish(ctx, tenant, call.Topic, call.Payload)
	default:
		err = fmt.Errorf("unknown call %q", call.Op)
	}
	if err != nil {
		reply.Failed = true
		reply.Value = ""
		var csErr *cserrors.CSError
		if errors.As(err, &csErr) {
			// Code and text come apart here and are joined again in the
			// process, so that the function sees the same error as it would
			// inside the invoker.
			reply.Code = string(csErr.Code)
			reply.Error = strings.TrimPrefix(csErr.Error(), string(csErr.Code)+": ")
		} else {
			reply.Error = err.Error()
		}
	}
	return reply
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

// stopped is the outcome of an invocation whose process gave none.
func stopped(reason string, job Job, cpuSeconds int) runtime.ExecutionOutput {
	out := runtime.ExecutionOutput{Status: "error", ResolvedCode: cserrors.CSRuntimeException}
	switch reason {
	case StoppedTimeout:
		out.Status = "timeout"
		out.ResolvedCode = cserrors.CSRuntimeTimeout
		out.Error = &domain.InvocationError{Type: runtime.ErrorTypeTimeout, Message: "runtime timeout: the function did not answer by its deadline"}
	case StoppedCanceled:
		out.Error = &domain.InvocationError{Type: runtime.ErrorTypeCanceled, Message: runtime.ErrCanceled.Error()}
	case StoppedMemory:
		out.ResolvedCode = cserrors.CSRuntimeMemory
		out.Error = &domain.InvocationError{Type: runtime.ErrorTypeMemoryLimit, Message: runtime.MemoryLimitMessage(job.MemoryMB)}
	case StoppedCPU:
		out.Error = &domain.InvocationError{Type: runtime.ErrorTypeCPULimit, Message: fmt.Sprintf("the function used more than %d seconds of processor time", cpuSeconds)}
	case StoppedStack:
		out.Error = &domain.InvocationError{Type: runtime.ErrorTypeStackOverflow, Message: "the function nested calls until the stack of its process was full"}
	default:
		out.Error = &domain.InvocationError{Type: runtime.ErrorTypeCrashed, Message: "the process that ran the function ended unexpectedly"}
	}
	return out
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
