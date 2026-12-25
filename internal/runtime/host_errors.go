package runtime

import (
	"errors"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// HostCallErrorCodes returns the codes a host call fails with, each with
// whether making the call again may succeed: errors.hostCalls of the host
// contract (spec/cs.host.v1.json). A runtime gives a function both when a
// call fails. The map is the caller's.
func HostCallErrorCodes() map[cserrors.Code]bool {
	return map[cserrors.Code]bool{
		cserrors.CSRuntimeCapDenied:   false,
		cserrors.CSEgressDenied:       false,
		cserrors.CSValidationFailed:   false,
		cserrors.CSStorageReadFailed:  true,
		cserrors.CSStorageWriteFailed: true,
		cserrors.CSStorageUnavailable: true,
		cserrors.CSStorageCASFailed:   true,
		cserrors.CSCodeQPublishFailed: true,
		cserrors.CSCodeQUnavailable:   true,
		cserrors.CSCodeQNotConnected:  false,
		cserrors.CSHTTPFetchFailed:    true,
		cserrors.CSCadenceHBFailed:    true,
		cserrors.CSCadenceCanceled:    false,
		cserrors.CSInternal:           true,
		// What cs.invoke fails with when the function it calls did not run,
		// or ran and failed.
		cserrors.CSNotFound:            false,
		cserrors.CSInvokeFailed:        false,
		cserrors.CSInvokeDepthExceeded: false,
		cserrors.CSRuntimeTimeout:      true,
		cserrors.CSConcurrencyLimit:    true,
		cserrors.CSTenantInflightLim:   true,
		cserrors.CSInvokerUnavailable:  true,
		cserrors.CSSignatureInvalid:    false,
		cserrors.CSSecretNotFound:      false,
		cserrors.CSSecretUnavailable:   true,
		// What the calls of the workflow API of Cadence fail with, besides
		// CS_NOT_FOUND and CS_RUNTIME_TIMEOUT.
		cserrors.CSAlreadyExists:         false,
		cserrors.CSCadenceUnavailable:    true,
		cserrors.CSCadenceQueryFailed:    false,
		cserrors.CSCadenceWorkflowFailed: false,
	}
}

// HostCallRetryable says whether a host call that failed with code may
// succeed when it is made again, as HostCallErrorCodes says of the code. A
// code it does not list is not retryable.
func HostCallRetryable(code cserrors.Code) bool {
	return HostCallErrorCodes()[code]
}

// callFailure is err, what the service behind the host call named call
// failed with, as the call fails: err itself when it carries a code of the
// platform or is a failure the platform detected (Error), and otherwise a
// failure with code, the code of the failure of that call, caused by err.
// Every runtime then gives a function the same code for the same failure.
func callFailure(err error, code cserrors.Code, call string) error {
	var coded *cserrors.CSError
	var detected *Error
	if err == nil || errors.As(err, &coded) || errors.As(err, &detected) {
		return err
	}
	return cserrors.Wrap(code, call, err)
}

// HostErrorCode is the code of the platform that err, the failure of a host
// call, carries, or CS_INTERNAL for one that carries none, as an error
// without a code of its own is everywhere in the platform. The host gives
// the failure of a service the code of its call (callFailure), so only an
// error nothing gave a code to is CS_INTERNAL.
func HostErrorCode(err error) cserrors.Code {
	var coded *cserrors.CSError
	if errors.As(err, &coded) {
		return coded.Code
	}
	var detected *Error
	if errors.As(err, &detected) {
		return detected.Code
	}
	return cserrors.CSInternal
}
