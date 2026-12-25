//go:build unix

package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// RunIfChild makes the calling process run one function, when it was started
// to do that, and then ends it. In any other process it returns at once. A
// program whose executable a Pool starts calls it first thing in main, with
// the Assembler of the runtimes it has besides cs-js: the process builds
// them once, for its first invocation, and runs every later one on them.
func RunIfChild(runtimes runtime.Assembler) {
	if os.Getenv(EnvMarker) != "1" {
		return
	}
	os.Exit(runChild(runtimes))
}

// IsChild reports whether this process was started to run a function.
func IsChild() bool { return os.Getenv(EnvMarker) == "1" }

// idleBeforeRelease is how long a process waits for its next invocation
// before it gives the memory of the last one back to the system.
const idleBeforeRelease = time.Second

// child is the side of the conversation that runs the function.
type child struct {
	r *bufio.Reader

	wmu sync.Mutex
	w   *os.File

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan replyMessage
	// cancel stops the invocation taken last. listen sets it when it takes
	// the invocation, before anything that follows on the pipe.
	cancel context.CancelCauseFunc

	// jobs carries the invocations, one at a time.
	jobs chan job
	// guard keeps the function within its memory. A process runs one
	// version of one function, so it is armed once.
	guard memoryGuard

	// streamed counts the log lines of the running invocation already
	// sent, which its outcome then need not repeat.
	streamed atomic.Int64

	// assemble builds the runtimes of the process besides cs-js, and
	// runtimes are what it built (see runner).
	assemble runtime.Assembler
	runtimes *builtRuntimes
	// egress is the policy the process compiled last (see egressMatcher).
	egress *compiledPolicy
}

// compiledPolicy is an egress policy and what was compiled from it.
type compiledPolicy struct {
	policy  egress.Policy
	matcher *egress.Matcher
}

type job struct {
	run runMessage
	// bundle are the bytes of the bundle as the process was sent them, the
	// same for every invocation.
	bundle []byte
	// ctx ends when the caller of the invocation went away, and stop ends
	// it once the invocation is over.
	ctx  context.Context
	stop context.CancelCauseFunc
}

func runChild(runtimes runtime.Assembler) int {
	in := os.NewFile(childReadFD, "invoker-to-function")
	out := os.NewFile(childWriteFD, "function-to-invoker")
	if in == nil || out == nil {
		fmt.Fprintln(os.Stderr, "worker: started without its pipes")
		return 1
	}
	// Nothing the function starts, such as a Python interpreter, may talk
	// to the invoker in its place.
	syscall.CloseOnExec(childReadFD)
	syscall.CloseOnExec(childWriteFD)
	// Nor may it open them, or anything else of this process, by its name
	// under /proc.
	preferAsVictim()
	Protect()

	c := &child{r: bufio.NewReaderSize(in, 64<<10), w: out, pending: map[uint64]chan replyMessage{}, jobs: make(chan job), assemble: runtimes}
	if err := c.send(frameReady, nil); err != nil {
		// Whoever set the marker in the environment of an ordinary start of
		// this program finds out here why it does nothing.
		fmt.Fprintf(os.Stderr, "worker: %s=1 is set, which makes this program run one function for an invoker, and no invoker started it: %v\n", EnvMarker, err)
		return 1
	}
	go c.listen()

	idle := time.NewTimer(idleBeforeRelease)
	defer idle.Stop()
	for {
		select {
		case next := <-c.jobs:
			if err := c.serve(next); err != nil {
				return 1
			}
			idle.Reset(idleBeforeRelease)
		case <-idle.C:
			// Nothing came after the last invocation. What it left behind
			// goes back to the system while the process waits.
			debug.FreeOSMemory()
		}
	}
}

// serve runs one invocation and sends its outcome to the invoker. Once the
// caller has its answer, the process collects what the invocation left
// behind when the next one should not start with it (memoryGuard.settle).
func (c *child) serve(next job) error {
	c.streamed.Store(0)
	output := c.execute(next.ctx, next.run, next.bundle)
	c.guard.disarm()
	next.stop(nil)
	if c.streamed.Load() > 0 {
		output.Logs = nil
	}
	if err := c.sendJSON(frameDone, doneMessage{Output: output}); err != nil {
		return err
	}
	c.guard.settle()
	return nil
}

func (c *child) execute(ctx context.Context, run runMessage, bundle []byte) (out runtime.ExecutionOutput) {
	defer func() {
		if rec := recover(); rec != nil {
			// For the operator, in the invoker's log. The caller is told
			// only that it happened.
			fmt.Fprintf(os.Stderr, "worker: the runtime panicked: %v\n", rec)
			out = runtime.ExecutionOutput{
				Status:       "error",
				Error:        &domain.InvocationError{Type: runtime.ErrorTypeRuntimePanic, Message: runtime.ErrRuntimePanic.Error()},
				ResolvedCode: cserrors.CSRuntimeException,
			}
		}
	}()
	setCPULimit(run.CPUSeconds)
	runner := c.runner(run)

	ctx = observability.WithParent(ctx, run.Request.ActivationID)
	ctx = observability.WithParentHosts(ctx, run.ParentHosts)
	ctx = observability.ContinueTrace(ctx, run.Trace)
	ctx = runtime.WithEnv(ctx, run.Env)
	if run.Egress != nil {
		ctx = runtime.WithEgressMatcher(ctx, c.egressMatcher(*run.Egress))
	}
	ctx = runtime.WithLimits(ctx, runtime.Limits{MemoryMB: run.MemoryMB})
	ctx = runtime.WithMemoryGuard(ctx, &c.guard)
	ctx = runtime.WithLogSink(ctx, c.log)
	return runner.Execute(ctx, bundle, run.Request)
}

// egressMatcher returns what the runtimes check the hosts of requests against
// under policy. A policy that cannot be read lets nothing out. The process
// runs the function of one tenant, whose policy comes with every invocation
// and seldom changes: it is compiled once, and again when an invocation
// comes with another. What was compiled is never changed, and invocations
// come one at a time.
func (c *child) egressMatcher(policy egress.Policy) *egress.Matcher {
	if c.egress != nil && samePolicy(c.egress.policy, policy) {
		return c.egress.matcher
	}
	matcher, err := egress.Compile(policy)
	if err != nil {
		matcher, _ = egress.Compile(egress.Policy{DefaultDeny: true})
	}
	c.egress = &compiledPolicy{policy: policy, matcher: matcher}
	return matcher
}

// samePolicy reports whether a and b say the same, entry for entry.
func samePolicy(a, b egress.Policy) bool {
	return a.DefaultDeny == b.DefaultDeny && slices.Equal(a.AllowedHosts, b.AllowedHosts) &&
		slices.Equal(a.AllowedCIDRs, b.AllowedCIDRs) && slices.Equal(a.DeniedHosts, b.DeniedHosts)
}

// listen takes what the invoker sends: invocations, the answers to what the
// running function asked, and word that its caller went away.
func (c *child) listen() {
	// The bundle is sent once, and every invocation gets the bytes it came
	// in, which nothing changes: the runtimes know a bundle again by its
	// bytes, and read it once (runtime.OpenBundles).
	var bundle []byte
	for {
		kind, payload, err := readFrame(c.r, maxFrameBytes)
		if err != nil {
			c.leave()
		}
		switch kind {
		case frameRun:
			var run runMessage
			if json.Unmarshal(payload, &run) != nil {
				fmt.Fprintln(os.Stderr, "worker: an invocation that cannot be read")
				os.Exit(1)
			}
			if run.BundleFollows {
				kind, payload, err := readFrame(c.r, maxFrameBytes)
				if err != nil {
					c.leave()
				}
				if kind != frameBundle {
					fmt.Fprintln(os.Stderr, "worker: expected a bundle")
					os.Exit(1)
				}
				bundle = payload
			}
			if bundle == nil {
				fmt.Fprintln(os.Stderr, "worker: an invocation without a bundle")
				os.Exit(1)
			}
			c.jobs <- c.take(run, bundle)
		case frameReply:
			var reply replyMessage
			if json.Unmarshal(payload, &reply) != nil {
				continue
			}
			c.mu.Lock()
			waiter := c.pending[reply.ID]
			delete(c.pending, reply.ID)
			c.mu.Unlock()
			if waiter != nil {
				waiter <- reply
			}
		case frameCancel:
			c.mu.Lock()
			cancel := c.cancel
			c.mu.Unlock()
			if cancel != nil {
				cancel(context.Canceled)
			}
		}
	}
}

// take makes the job of an invocation that listen read, with the context the
// function runs in. The context is in place before listen reads the next
// frame: the invoker may tell the process that the caller went away right
// after it handed the invocation over, before the loop that runs jobs has
// taken this one, and that word must reach this invocation and no other.
func (c *child) take(run runMessage, bundle []byte) job {
	ctx, stop := context.WithCancelCause(context.Background())
	c.mu.Lock()
	c.cancel = stop
	c.mu.Unlock()
	return job{run: run, bundle: bundle, ctx: ctx, stop: stop}
}

// leave ends the process because the invoker is gone or has no more use for
// it. What a function started goes too: this process leads its group
// whenever a Pool started it.
func (c *child) leave() {
	if syscall.Getpgrp() == os.Getpid() {
		_ = syscall.Kill(0, syscall.SIGKILL)
	}
	os.Exit(0)
}

func (c *child) send(kind byte, payload []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return writeFrame(c.w, kind, payload)
}

func (c *child) sendJSON(kind byte, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.send(kind, raw)
}

func (c *child) log(line string) {
	if c.send(frameLog, []byte(line)) == nil {
		c.streamed.Add(1)
	}
}

// call asks the invoker for something and waits for its answer.
func (c *child) call(ctx context.Context, msg callMessage) (replyMessage, error) {
	answer := make(chan replyMessage, 1)
	c.mu.Lock()
	c.nextID++
	msg.ID = c.nextID
	c.pending[msg.ID] = answer
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, msg.ID)
		c.mu.Unlock()
	}()
	if err := c.sendJSON(frameCall, msg); err != nil {
		return replyMessage{}, err
	}
	select {
	case reply := <-answer:
		if reply.Failed {
			if reply.Code != "" {
				return reply, cserrors.New(cserrors.Code(reply.Code), reply.Error)
			}
			return reply, errors.New(reply.Error)
		}
		return reply, nil
	case <-ctx.Done():
		return replyMessage{}, ctx.Err()
	}
}

// remoteKV is the function's keys, kept by the invoker. The tenant argument
// is not sent: the invoker uses the tenant of the invocation it gave this
// process.
type remoteKV struct{ c *child }

func (k remoteKV) Get(ctx context.Context, _, key string) (string, error) {
	reply, err := k.c.call(ctx, callMessage{Op: opKVGet, Key: key})
	return reply.Value, err
}

func (k remoteKV) Set(ctx context.Context, _, key, value string, ttlSeconds int) error {
	_, err := k.c.call(ctx, callMessage{Op: opKVSet, Key: key, Value: value, TTL: ttlSeconds})
	return err
}

func (k remoteKV) Del(ctx context.Context, _, key string) error {
	_, err := k.c.call(ctx, callMessage{Op: opKVDel, Key: key})
	return err
}

func (k remoteKV) Incr(ctx context.Context, _, key string, delta int64, ttlSeconds int) (int64, error) {
	reply, err := k.c.call(ctx, callMessage{Op: opKVIncr, Key: key, Delta: delta, TTL: ttlSeconds})
	if err != nil {
		return 0, err
	}
	sum, err := strconv.ParseInt(reply.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("kv.incr: the invoker answered %q: %w", reply.Value, err)
	}
	return sum, nil
}

func (k remoteKV) SetIf(ctx context.Context, _, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error) {
	reply, err := k.c.call(ctx, callMessage{Op: opKVSetIf, Key: key, Value: value, Cond: &cond, TTL: ttlSeconds})
	if err != nil {
		return false, err
	}
	return reply.Value == "true", nil
}

// remoteCodeQ publishes through the invoker.
type remoteCodeQ struct{ c *child }

func (q remoteCodeQ) Publish(ctx context.Context, _, topic string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = q.c.call(ctx, callMessage{Op: opCodeQPublish, Topic: topic, Payload: raw})
	return err
}

// remoteInvoker runs the functions that the function calls through the
// invoker, which knows the invocation it gave this process: the caller
// argument is not sent.
type remoteInvoker struct{ c *child }

func (i remoteInvoker) InvokeFunction(ctx context.Context, _ domain.InvocationRequest, call domain.FunctionCall) (domain.InvocationResult, error) {
	reply, err := i.c.call(ctx, callMessage{Op: opInvoke, Call: &call})
	if err != nil {
		return domain.InvocationResult{}, err
	}
	var result domain.InvocationResult
	if err := json.Unmarshal([]byte(reply.Value), &result); err != nil {
		return domain.InvocationResult{}, fmt.Errorf("cs.invoke: the invoker answered %q: %w", reply.Value, err)
	}
	return result, nil
}

// remoteCadence records heartbeats through the invoker, which knows the task
// of the invocation it gave this process: the token argument is not sent.
type remoteCadence struct{ c *child }

func (h remoteCadence) RecordActivityTaskHeartbeat(ctx context.Context, _, details []byte) (bool, error) {
	reply, err := h.c.call(ctx, callMessage{Op: opCadenceHeartbeat, Payload: details})
	return reply.Value == cancelRequested, err
}
