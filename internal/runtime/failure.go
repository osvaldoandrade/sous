package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// The error types of failures that a runtime detects as they happen, next to
// the ones of the limits in limits.go.
const (
	// ErrorTypeException: the function threw, or failed in a way of its own.
	ErrorTypeException = "Exception"
	// ErrorTypeTimeout: the function did not finish by its deadline.
	ErrorTypeTimeout = "Timeout"
	// ErrorTypeCanceled: whoever waited for the invocation went away, and
	// the function was stopped.
	ErrorTypeCanceled = "Canceled"
	// ErrorTypeImport: a cs-js function imported what its bundle does not
	// have.
	ErrorTypeImport = "ImportError"
	// ErrorTypeEgressDenied: the tenant's egress policy refused a request of
	// the function.
	ErrorTypeEgressDenied = "EgressDenied"
	// ErrorTypeCapabilityDenied: the audit hook of cs-python refused what
	// the function did, and the function ended with that refusal.
	ErrorTypeCapabilityDenied = "CapabilityDenied"
	// ErrorTypeRuntimePanic: the runtime itself failed while it ran the
	// function.
	ErrorTypeRuntimePanic = "RuntimePanic"
)

// Error is a failure of an invocation that the platform detected where it
// happened: the deadline passed, the caller went away, a request was refused.
// It says how the invocation is reported. Nothing a function throws or
// prints is one, so the text of an error never decides how a failure is
// classified (see Classify).
type Error struct {
	// Code is the code the invocation resolves to.
	Code cserrors.Code
	// Type is the error type the invocation is reported with.
	Type string
	// Err is what happened. Its text is the message of the failure.
	Err error
}

func (e *Error) Error() string { return e.Err.Error() }

func (e *Error) Unwrap() error { return e.Err }

// Status is the status of an invocation that failed with e.
func (e *Error) Status() string {
	if e.Code == cserrors.CSRuntimeTimeout {
		return "timeout"
	}
	return "error"
}

var (
	// ErrDeadlineExceeded is what stops a function at its deadline.
	ErrDeadlineExceeded = &Error{Code: cserrors.CSRuntimeTimeout, Type: ErrorTypeTimeout, Err: errors.New("runtime timeout")}
	// ErrCanceled is what stops a function whose caller went away.
	ErrCanceled = &Error{Code: cserrors.CSRuntimeException, Type: ErrorTypeCanceled, Err: errors.New("the invocation was canceled: its caller stopped waiting")}
	// ErrRuntimePanic is how an invocation fails when its runtime panicked.
	// The caller is told only that it happened: see Recovered.
	ErrRuntimePanic = &Error{Code: cserrors.CSRuntimeException, Type: ErrorTypeRuntimePanic, Err: errors.New("the runtime failed while executing the function")}
)

// Recovered logs what a runtime recovered from while it ran a function,
// for the operator, and returns ErrRuntimePanic. What panicked may be a
// host function or the engine: it ends the invocation, not the process that
// runs it.
func Recovered(ctx context.Context, recovered any) error {
	slog.ErrorContext(ctx, "the runtime of a function panicked", "activation_id", observability.ParentFrom(ctx), "panic", fmt.Sprint(recovered))
	return ErrRuntimePanic
}

// Classify says how an invocation that failed with err is reported. runCtx is
// the context the function ran under.
//
// Only what the platform detected decides: an Error in err, raised where the
// condition was detected; the end of runCtx, when err is that end reaching
// the function; and a code the platform put on err for a refused request or
// a missing import. A wait of the function that ended with a deadline of its
// own, such as a request with a shorter timeout, did not make the function
// time out. The text of err, which the function or a service it calls
// chooses, decides nothing. Every other failure is an Exception.
func Classify(runCtx context.Context, err error) *Error {
	var detected *Error
	if errors.As(err, &detected) {
		return &Error{Code: detected.Code, Type: detected.Type, Err: err}
	}
	if ended := contextFailure(runCtx); ended != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		return &Error{Code: ended.Code, Type: ended.Type, Err: err}
	}
	var coded *cserrors.CSError
	if errors.As(err, &coded) {
		if errType := codedType(coded.Code); errType != "" {
			return &Error{Code: coded.Code, Type: errType, Err: err}
		}
	}
	return &Error{Code: cserrors.CSRuntimeException, Type: ErrorTypeException, Err: err}
}

// codedType is the error type that a code the platform put on a failure
// reports it with, or "" for a code that leaves the failure an Exception.
func codedType(code cserrors.Code) string {
	switch code {
	case cserrors.CSEgressDenied:
		return ErrorTypeEgressDenied
	case cserrors.CSImportNotFound:
		return ErrorTypeImport
	default:
		return ""
	}
}

// contextFailure is the failure that the end of an invocation's context
// means, or nil while it has not ended.
func contextFailure(runCtx context.Context) *Error {
	switch err := runCtx.Err(); {
	case errors.Is(err, context.DeadlineExceeded):
		return ErrDeadlineExceeded
	case errors.Is(err, context.Canceled):
		return ErrCanceled
	}
	return nil
}
