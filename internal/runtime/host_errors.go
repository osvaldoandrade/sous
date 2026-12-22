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
	}
}

// HostErrorCode is the code of the platform that err, the failure of a host
// call, carries, or CS_INTERNAL for one that carries none, as an error
// without a code of its own is everywhere in the platform.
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
