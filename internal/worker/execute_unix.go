//go:build unix

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// handOverAttempts is how many processes an invocation is offered to before
// it fails. A process that waited may have died since; one that does not
// take the invocation ran nothing, so another gets it.
const handOverAttempts = 3

// errTooLate says the deadline of an invocation passed before a process took
// it. The function did not run, and must not: its caller is gone.
var errTooLate = errors.New("worker: the deadline passed before a process took the invocation")

// Execute runs one invocation in a process of its own and returns its
// outcome. An error means the invocation could not be given to a process;
// the function did not run then.
//
// When ctx ends because its deadline passed, or the job's deadline passes
// without an answer, the outcome is a timeout. When ctx is canceled, the
// function is stopped and the outcome says so.
func (p *Pool) Execute(ctx context.Context, job Job) (runtime.ExecutionOutput, error) {
	run := p.runMessage(job)
	w, err := p.start(ctx, job, &run)
	if errors.Is(err, errTooLate) {
		return stopped(StoppedTimeout, job, 0), nil
	}
	if err != nil {
		return runtime.ExecutionOutput{}, err
	}
	// The process is kept only if it answers in a way that leaves it fit
	// for another run. Whatever else happens, it ends.
	kept := false
	defer func() {
		if !kept {
			w.stop()
		}
	}()
	started := time.Now()
	end, reason := p.await(ctx, w, job)
	if reason == "" && end.output != nil {
		out := end.outcome()
		if fitForMore(out) {
			kept = true
			p.keep(job.Function, w)
		}
		return out, nil
	}
	return p.unanswered(ctx, w, job, end, reason, run.CPUSeconds, started), nil
}

// runMessage is the invocation as its process gets it, but for what depends
// on the process and the time it gets it at.
func (p *Pool) runMessage(job Job) runMessage {
	return runMessage{
		Request:           job.Request,
		Env:               job.Env,
		Egress:            job.Egress,
		MemoryMB:          job.MemoryMB,
		MaxResultBytes:    p.cfg.MaxResultBytes,
		MaxErrorBytes:     p.cfg.MaxErrorBytes,
		MaxLogBytes:       p.cfg.MaxLogBytes,
		CodeCacheBytes:    p.cfg.CodeCacheBytes,
		AllowPrivateHosts: p.cfg.AllowPrivateHosts,
		IsolatePython:     p.cfg.IsolatePython,
		ParentHosts:       p.cfg.ParentActivationHosts,
		Trace:             job.Trace,
	}
}

// start gives the invocation to a process and returns it. It fails with
// errTooLate when the deadline of the job passed first.
func (p *Pool) start(ctx context.Context, job Job, run *runMessage) (*process, error) {
	for attempt := 1; ; attempt++ {
		w, how, err := p.acquire(ctx, job)
		if err != nil {
			return nil, err
		}
		header, err := handOverHeader(w, job, run)
		if err != nil {
			w.stop()
			return nil, fmt.Errorf("worker: %w", err)
		}
		if err = w.handOver(header, job, run.BundleFollows); err == nil {
			if p.cfg.Started != nil {
				p.cfg.Started(how)
			}
			return w, nil
		}
		w.stop()
		if attempt == handOverAttempts {
			return nil, fmt.Errorf("worker: the process did not take the invocation: %w", err)
		}
	}
}

// acquire takes a process for the job, and says how it came by it. Starting
// a process is given until the deadline of the invocation.
func (p *Pool) acquire(ctx context.Context, job Job) (*process, string, error) {
	takeCtx, endTake := context.WithDeadline(ctx, job.Deadline)
	w, how, err := p.take(takeCtx, job.Function)
	endTake()
	if err != nil {
		if time.Now().After(job.Deadline) {
			return nil, "", errTooLate
		}
		return nil, "", fmt.Errorf("worker: no process for the invocation: %w", err)
	}
	if time.Now().After(job.Deadline) {
		p.giveBack(w, how)
		return nil, "", errTooLate
	}
	return w, how, nil
}

// handOverHeader completes run for the process w and encodes it.
func handOverHeader(w *process, job Job, run *runMessage) ([]byte, error) {
	// Two processors for as long as the function may still run, and a
	// little: the timeout ends the function long before, unless something
	// is wrong.
	run.CPUSeconds = processorsPerFunction*int(math.Ceil(time.Until(job.Deadline).Seconds())) + 2
	run.BundleFollows = !w.hasBundle
	return json.Marshal(run)
}

// handOver sends the invocation to the process, and the bundle when the
// process does not hold it yet. Once it took them, the process belongs to
// the function of the job.
func (w *process) handOver(header []byte, job Job, bundleFollows bool) error {
	err := w.send(frameRun, header)
	if err == nil && bundleFollows {
		err = w.send(frameBundle, job.Bundle)
	}
	if err != nil {
		return err
	}
	w.hasBundle = true
	w.function = job.Function
	w.uses++
	return nil
}

// await serves the process until it answers. A process that does not answer
// by the deadline of the job, or whose caller went away and that does not
// stop in time, is ended, and what it logged until then is collected. reason
// is why the invocation ended without an answer, or "" when it has one.
func (p *Pool) await(ctx context.Context, w *process, job Job) (end served, reason string) {
	// What the function asks of the platform ends with the invocation at
	// the latest.
	callCtx, endCalls := context.WithDeadline(ctx, job.Deadline.Add(deadlineGrace))
	defer endCalls()
	done := make(chan served, 1)
	go func() { done <- p.serve(callCtx, w, job) }()

	deadline := time.NewTimer(max(time.Until(job.Deadline), 0) + deadlineGrace)
	defer deadline.Stop()

	ended := false // the conversation with the process is over
	select {
	case end = <-done:
		ended = true
	case <-deadline.C:
		reason = StoppedTimeout
	case <-ctx.Done():
		end, ended, reason = askToStop(ctx, w, done)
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
	return end, reason
}

// askToStop handles the end of ctx while the function runs. Past its
// deadline, the invocation timed out. When the caller went away, the runtime
// stops the function and answers with what it has; a process that does not
// answer within cancelGrace is ended by the caller of askToStop.
func askToStop(ctx context.Context, w *process, done <-chan served) (end served, ended bool, reason string) {
	if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return served{}, false, StoppedTimeout
	}
	_ = w.send(frameCancel, nil)
	select {
	case end = <-done:
		if end.output != nil {
			return end, true, ""
		}
		return end, true, StoppedCanceled
	case <-time.After(cancelGrace):
		return served{}, false, StoppedCanceled
	}
}

// outcome is the outcome the process sent, with what was logged around it.
func (s served) outcome() runtime.ExecutionOutput {
	out := *s.output
	if len(out.Logs) == 0 {
		out.Logs = s.logs
	}
	out.Truncated = out.Truncated || s.truncated
	return out
}

// fitForMore reports whether the process that answered with out may run the
// function again. A function that reached an outcome of its own, be it a
// failure, leaves its process fit for another run. One that was stopped at
// its deadline or by its caller does not: the runtime interrupted it
// wherever it was. The runtime set the type where it detected the
// condition, never from the text of an error.
func fitForMore(out runtime.ExecutionOutput) bool {
	if out.Status == "success" {
		return true
	}
	if out.Error == nil {
		return false
	}
	switch out.Error.Type {
	case runtime.ErrorTypeTimeout, runtime.ErrorTypeCanceled, runtime.ErrorTypeRuntimePanic:
		return false
	default:
		return true
	}
}

// unanswered is the outcome of an invocation whose process ended without an
// answer, and says why to the pool's Stopped.
func (p *Pool) unanswered(ctx context.Context, w *process, job Job, end served, reason string, cpuSeconds int, started time.Time) runtime.ExecutionOutput {
	if reason == "" {
		reason = w.verdict()
	}
	if p.cfg.Stopped != nil {
		p.cfg.Stopped(reason)
	}
	out := stopped(reason, job, cpuSeconds)
	out.Logs = end.logs
	out.Truncated = end.truncated
	out.DurationMS = time.Since(started).Milliseconds()
	if reason == StoppedCrash {
		// What the process printed may hold what the function had, its
		// secrets among it.
		p.warn(ctx, fmt.Sprintf("the process of a function ended unexpectedly tenant=%s activation_id=%s state=%v: %s",
			job.Request.Tenant, job.Request.ActivationID, w.cmd.ProcessState, runtime.Redact(strings.TrimSpace(w.stderr.String()), job.Env)))
	}
	return out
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
