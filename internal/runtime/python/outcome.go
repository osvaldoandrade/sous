package python

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// ErrorTypeResponseDecode is the error type of an invocation whose
// interpreter sent over its bridge what is not a frame of its protocol: a
// frame too large, cut short, not JSON, or where the protocol does not allow
// it. The runner ends such an interpreter at once.
const ErrorTypeResponseDecode = "ResponseDecodeError"

// settle makes out the outcome of a run of the interpreter that ended as
// ended says: the answer it sent, or why it has none.
func (r *Runner) settle(runCtx context.Context, out *rt.ExecutionOutput, h *rt.Host, run *interpreterRun, ended *ending) {
	s := ended.session
	if s.ending != nil {
		r.settleAnswer(runCtx, out, h, run, s)
		return
	}
	switch {
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		// exec.CommandContext killed the interpreter at the deadline.
		out.SetFailure(rt.ErrDeadlineExceeded, "python3 runtime timeout", r.maxErrorBytes)
	case errors.Is(runCtx.Err(), context.Canceled):
		// Whoever waited for the invocation went away, and the interpreter
		// was killed.
		out.SetFailure(rt.ErrCanceled, rt.ErrCanceled.Error(), r.maxErrorBytes)
	case errors.Is(ended.err, ErrIsolationUnavailable):
		// The interpreter did not start: this invoker cannot close it off.
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: ErrorTypeIsolationUnavailable, Message: ended.err.Error()}
		out.ResolvedCode = cserrors.CSRuntimeException
	case ended.broken != nil:
		r.brokenBridge(out, ended.broken.Error())
	case ended.err != nil:
		out.Status = "error"
		out.Error, out.ResolvedCode = r.exitFailure(run, ended.err)
		out.Error.Message = h.Redact(out.Error.Message)
	case s.cut:
		r.brokenBridge(out, errFrameCut.Error())
	default:
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: rt.ErrorTypeException, Message: "the interpreter ended without an answer"}
		out.ResolvedCode = cserrors.CSRuntimeException
	}
}

// settleAnswer makes out the outcome of the answer the interpreter sent: the
// response the handler's value makes, by the rule of every runtime, or the
// failure it reported; unless the request used more processor time than it
// may, which only a kept interpreter lets it do before the system ends it. An
// answer whose processor time is not known stands: the limit of the system
// held the request, and the interpreter serves no other (fitForMore).
func (r *Runner) settleAnswer(runCtx context.Context, out *rt.ExecutionOutput, h *rt.Host, run *interpreterRun, s *session) {
	if s.cpu.known && s.cpu.spent > float64(run.allowance) {
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: rt.ErrorTypeCPULimit, Message: cpuLimitMessage(run.allowance)}
		out.ResolvedCode = cserrors.CSRuntimeException
		return
	}
	if s.ending.Type == frameResult {
		res, err := rt.ResponseOfJSON(s.ending.Value)
		var invalid *rt.Error
		switch {
		case errors.As(err, &invalid):
			out.SetFailure(invalid, h.Redact(invalid.Error()), r.maxErrorBytes)
		case err != nil:
			r.brokenBridge(out, err.Error())
		default:
			// The response is cut to the cap as every runtime's is: by its
			// body, so that what is stored fits.
			out.SetResult(res, r.maxResultBytes)
		}
		return
	}
	failure := rt.Classify(runCtx, s.failure(s.ending.Error))
	out.SetFailure(failure, h.Redact(failure.Error()), r.maxErrorBytes)
}

// brokenBridge makes out the outcome of an interpreter that broke its bridge.
func (r *Runner) brokenBridge(out *rt.ExecutionOutput, why string) {
	out.Status = "error"
	out.Error = &domain.InvocationError{Type: ErrorTypeResponseDecode, Message: why}
	out.ResolvedCode = cserrors.CSRuntimeException
}

// exitFailure is how an interpreter that exited with execErr failed.
//
// The message is the tail of stderr (capped at maxErrorBytes) so the
// operator sees a Python traceback in the activation record. A refusal of
// the audit hook that ended the function ends the interpreter with
// exitCapabilityDenied (see runSource); what the function wrote does not
// count. An interpreter that ended with exitParentGone, where it watches for
// the end of the process that started it, ended for no failure of its
// function.
func (r *Runner) exitFailure(run *interpreterRun, execErr error) (*domain.InvocationError, cserrors.Code) {
	tail := run.stderrTail.String(r.maxErrorBytes)
	if tail == "" {
		tail = execErr.Error()
	}
	mapped := cserrors.CSRuntimeException
	errType := rt.ErrorTypeException
	var exitErr *exec.ExitError
	if errors.As(execErr, &exitErr) && exitErr.ExitCode() == exitCapabilityDenied {
		mapped = cserrors.CSRuntimeCapDenied
		errType = rt.ErrorTypeCapabilityDenied
	}
	// The interpreter ended as it does when the process that started it is
	// gone (parentWatchSource). This runner is that process, and reads it:
	// whatever made the interpreter end so, its function did not fail.
	if watchesParent && exitErr != nil && exitErr.ExitCode() == exitParentGone {
		errType = rt.ErrorTypeCrashed
		tail = "the interpreter ended itself as though the process that started it were gone"
	}
	// The interpreter ran into the memory limit of its process, and the
	// function did not handle it: the traceback ends in MemoryError, or,
	// with no memory left to print one, Python names the exception it
	// could not print. Only where the limit exists; elsewhere a
	// MemoryError is the machine's, not the function's limit.
	if memoryLimited && endedInMemoryError(run.stderrTail.String(4096)) {
		mapped = cserrors.CSRuntimeMemory
		errType = rt.ErrorTypeMemoryLimit
		tail = rt.MemoryLimitMessage(run.memoryMB)
	}
	// The system ended the interpreter at its limit of processor time.
	// A function that computes on several threads reaches it before its
	// timeout.
	if state := run.cmd.ProcessState; state != nil && endedAtCPULimit(state.UserTime()+state.SystemTime(), time.Duration(run.cpuSeconds)*time.Second, killed(state)) {
		errType = rt.ErrorTypeCPULimit
		tail = cpuLimitMessage(run.allowance)
	}
	return &domain.InvocationError{Type: errType, Message: tail}, mapped
}

// endedAtCPULimit reports whether a process that is reported to have used
// used of processor time ended because the system held it to limit. killed
// says that the system ended it with SIGKILL, as it does at that limit.
//
// The system enforces the limit on the ticks it charged the process, and
// reports afterwards the time the process ran. With the processors to
// itself the two agree to a tick (rt.CPUTimeSlack). On a machine that shares
// them, a process that computes without pause is charged whole ticks of
// which it ran most, and the limit comes before the reported time reaches
// it: a process the system killed that is reported to have run for seven
// eighths of its limit ended at it. A process that ended in another way, or
// was killed further from the limit, ended for another reason.
func endedAtCPULimit(used, limit time.Duration, killed bool) bool {
	if used >= limit-rt.CPUTimeSlack {
		return true
	}
	return killed && used >= limit-limit/8
}

// cpuLimitMessage is the message of an invocation that used more than its
// allowance of processor time, in seconds.
func cpuLimitMessage(allowance int) string {
	return fmt.Sprintf("the function used more than %d seconds of processor time", allowance)
}

// memoryLimited says whether the interpreter is held to the function's
// memory on this system (see limitsSource).
const memoryLimited = goruntime.GOOS == "linux"

// endedInMemoryError reports whether what Python printed as it ended says it
// ended for want of memory.
func endedInMemoryError(stderr string) bool {
	lines := strings.Split(strings.TrimRight(stderr, "\n"), "\n")
	last := strings.TrimSpace(lines[len(lines)-1])
	if last == "MemoryError" || strings.HasPrefix(last, "MemoryError:") {
		return true
	}
	return strings.Contains(stderr, "object type name: MemoryError")
}
