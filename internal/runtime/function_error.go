package runtime

import (
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// FunctionError is a failure a function chose: a code of its own, what it
// says, and whether running the work again may succeed. A runtime reports
// one when the function fails on purpose; its JSON form is how a runtime
// outside Go hands one over (see the errors of spec/cs.host.v1.json).
//
// It fails the invocation as an Exception, like anything a function throws,
// whose InvocationError carries the code and the word on retrying (see
// SetFailure). Queued work honours that word (invocation.Repeats).
type FunctionError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Retryable is nil when the function said nothing about retrying.
	Retryable *bool `json:"retryable,omitempty"`
}

// Error returns what the function said.
func (e *FunctionError) Error() string { return e.Message }

// NewFunctionError returns the failure a function chose, or a validation
// failure when code is not one a function may choose
// (domain.ValidateFunctionErrorCode). A runtime throws what it returns
// either way.
func NewFunctionError(code, message string, retryable *bool) error {
	if err := domain.ValidateFunctionErrorCode(code); err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "invalid error code", err)
	}
	return &FunctionError{Code: code, Message: message, Retryable: retryable}
}
