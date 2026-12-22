package python

import (
	"bytes"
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

// settle makes out the outcome of a run of the interpreter that ended with
// execErr: a timeout, a failure, or the response it wrote on stdout.
func (r *Runner) settle(runCtx context.Context, out *rt.ExecutionOutput, run *interpreterRun, execErr error) {
	// Timeout: context.WithTimeout fires first and Run returns the
	// context error; exec.CommandContext also kills the child when
	// the context is done so we don't leak a Python interpreter.
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		out.Status = "timeout"
		out.Error = &domain.InvocationError{Type: rt.ErrorTypeTimeout, Message: "python3 runtime timeout"}
		out.ResolvedCode = cserrors.CSRuntimeTimeout
		return
	}
	// The interpreter did not start: this invoker cannot close it off.
	if errors.Is(execErr, ErrIsolationUnavailable) {
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: ErrorTypeIsolationUnavailable, Message: execErr.Error()}
		out.ResolvedCode = cserrors.CSRuntimeException
		return
	}
	if execErr != nil {
		out.Status = "error"
		out.Error, out.ResolvedCode = r.exitFailure(run, execErr)
		return
	}
	res, parseErr := parseResponse(run.stdout.Bytes())
	var invalid *rt.Error
	if errors.As(parseErr, &invalid) {
		// JSON that breaks the response rule fails as in every runtime.
		out.SetFailure(invalid, invalid.Error(), r.maxErrorBytes)
		return
	}
	if parseErr != nil {
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: "ResponseDecodeError", Message: parseErr.Error()}
		out.ResolvedCode = cserrors.CSRuntimeException
		return
	}
	// The response read from stdout is cut to the cap as every runtime's
	// is: by its body, so that what is stored fits.
	out.SetResult(res, r.maxResultBytes)
}

// exitFailure is how an interpreter that exited with execErr failed.
//
// The message is the tail of stderr (capped at maxErrorBytes) so the
// operator sees a Python traceback in the activation record. A refusal of
// the audit hook that ended the function ends the interpreter with
// exitCapabilityDenied (see runSource); what the function wrote does not
// count.
func (r *Runner) exitFailure(run *interpreterRun, execErr error) (*domain.InvocationError, cserrors.Code) {
	tail := run.stderr.TailString(r.maxErrorBytes)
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
	// The interpreter ran into the memory limit of its process, and the
	// function did not handle it: the traceback ends in MemoryError, or,
	// with no memory left to print one, Python names the exception it
	// could not print. Only where the limit exists; elsewhere a
	// MemoryError is the machine's, not the function's limit.
	if memoryLimited && endedInMemoryError(run.stderr.TailString(4096)) {
		mapped = cserrors.CSRuntimeMemory
		errType = rt.ErrorTypeMemoryLimit
		tail = rt.MemoryLimitMessage(run.memoryMB)
	}
	// The system ended the interpreter at its limit of processor time.
	// A function that computes on several threads reaches it before its
	// timeout. The system counts in ticks, and reports a hair less than
	// the limit it enforced.
	if state := run.cmd.ProcessState; state != nil && state.UserTime()+state.SystemTime() >= time.Duration(run.cpuSeconds)*time.Second-rt.CPUTimeSlack {
		errType = rt.ErrorTypeCPULimit
		tail = fmt.Sprintf("the function used more than %d seconds of processor time", run.cpuSeconds)
	}
	return &domain.InvocationError{Type: errType, Message: tail}, mapped
}

// stdoutLimit is how much of what the interpreter writes on stdout is read:
// four times the cap of the result, so that a response somewhat larger than
// the cap can still be read and then cut to it, as in the other runtimes. A
// response beyond it cannot be read whole and fails the invocation.
func stdoutLimit(maxResultBytes int) int {
	return 4 * maxResultBytes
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

// parseResponse is the response of the JSON on the last line of stdout, by
// the rule of every runtime (rt.ResponseOfJSON): no output is an empty
// 200. JSON that breaks the rule fails with an rt.Error; a last line that
// is not JSON, such as what an interpreter that crashed left, with an error
// of its own.
func parseResponse(raw []byte) (*domain.FunctionResponse, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return rt.ResponseOf(nil)
	}
	// Some agent-generated Python ends its handler with print(json.dumps(...)).
	// Take only the LAST non-empty line so a function that does both a
	// progress print on stdout and then emits the envelope still works.
	lines := splitNonEmptyLines(trimmed)
	res, err := rt.ResponseOfJSON(lines[len(lines)-1])
	if errors.Is(err, rt.ErrResponseNotJSON) {
		return nil, fmt.Errorf("invalid response: not JSON")
	}
	return res, err
}

// splitNonEmptyLines splits on \n and drops blank trailing lines.
// We don't use bufio.Scanner here because it has a default 64 KiB cap
// and we'd rather fail on the parse step than silently truncate.
func splitNonEmptyLines(b []byte) [][]byte {
	parts := bytes.Split(b, []byte{'\n'})
	out := make([][]byte, 0, len(parts))
	for _, p := range parts {
		if trimmed := bytes.TrimSpace(p); len(trimmed) > 0 {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		out = append(out, bytes.TrimSpace(b))
	}
	return out
}
