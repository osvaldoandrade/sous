package runtime

import (
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ExecutionOutput is the outcome of one invocation, as every runtime reports
// it.
type ExecutionOutput struct {
	Status       string
	Result       *domain.FunctionResponse
	Error        *domain.InvocationError
	Logs         []string
	Truncated    bool
	DurationMS   int64
	ResolvedCode cserrors.Code
	// Runtime names the runtime that ran the function, once the manifest
	// was read.
	Runtime string
	// Timing says where the time went in the runtime. A process that was
	// ended without an answer says nothing of it.
	Timing Timing
}

// Failed is the outcome of an invocation that failed before its function
// could run, such as on a bundle that cannot be read: an error of type typ,
// with msg, resolved to code, that took the time since start.
func Failed(typ, msg string, code cserrors.Code, start time.Time) ExecutionOutput {
	return ExecutionOutput{
		Status:       "error",
		Error:        &domain.InvocationError{Type: typ, Message: msg},
		ResolvedCode: code,
		DurationMS:   time.Since(start).Milliseconds(),
	}
}

// SetFailure makes out the outcome of a function that failed with f,
// reported with msg cut to maxErrorBytes. A failure the function chose
// (FunctionError) keeps its code, when it is one a function may choose, and
// its word on retrying.
func (out *ExecutionOutput) SetFailure(f *Error, msg string, maxErrorBytes int) {
	if len(msg) > maxErrorBytes {
		msg = msg[:maxErrorBytes]
		out.Truncated = true
	}
	out.Status = f.Status()
	out.Error = &domain.InvocationError{Type: f.Type, Message: msg}
	out.ResolvedCode = f.Code
	var chosen *FunctionError
	if errors.As(f, &chosen) {
		if domain.ValidateFunctionErrorCode(chosen.Code) == nil {
			out.Error.Code = chosen.Code
		}
		out.Error.Retryable = chosen.Retryable
	}
}

// SetResult makes out the outcome of a function that answered res: res is
// checked to have the shape of a response and cut to maxResultBytes (see
// CapResult). An answer without that shape fails the invocation instead.
func (out *ExecutionOutput) SetResult(res *domain.FunctionResponse, maxResultBytes int) {
	if err := domain.ValidateResultShape(res); err != nil {
		out.Status = "error"
		out.Error = &domain.InvocationError{Type: "ValidationError", Message: err.Error()}
		out.ResolvedCode = cserrors.CSRuntimeException
		return
	}
	res, cut := CapResult(res, maxResultBytes)
	out.Truncated = out.Truncated || cut
	out.Status = "success"
	out.Result = res
	out.ResolvedCode = ""
}
