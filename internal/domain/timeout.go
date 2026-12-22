package domain

import cserrors "github.com/osvaldoandrade/sous/internal/errors"

// StatusTimeout is the status of an activation whose function did not end by
// its deadline.
const StatusTimeout = "timeout"

// TimedOut reports whether the function of the invocation did not end by its
// deadline.
func (r InvocationResult) TimedOut() bool { return r.Status == StatusTimeout }

// TimeoutError is the error a caller that waited gets when the function did
// not end by its deadline: CS_RUNTIME_TIMEOUT, which names the activation so
// that the caller can read its record and log. A client receives it as 504.
func (r InvocationResult) TimeoutError() error {
	return cserrors.New(cserrors.CSRuntimeTimeout, "the function did not end by its deadline; activation "+r.ActivationID)
}
