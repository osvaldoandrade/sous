package httpx

import (
	"net/http"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// statuses are the HTTP statuses of the error codes. A code is answered with
// its status whatever the message of the error says.
var statuses = map[cserrors.Code]int{
	cserrors.CSValidationFailed:           http.StatusBadRequest,
	cserrors.CSValidationManifest:         http.StatusBadRequest,
	cserrors.CSValidationBundle:           http.StatusBadRequest,
	cserrors.CSValidationName:             http.StatusBadRequest,
	cserrors.CSValidationUnsupportedCodec: http.StatusBadRequest,
	cserrors.CSRuntimeUnsupported:         http.StatusBadRequest,
	cserrors.CSSignatureMissing:           http.StatusBadRequest,
	cserrors.CSSignatureInvalid:           http.StatusBadRequest,

	cserrors.CSAuthnMissingToken: http.StatusUnauthorized,
	cserrors.CSAuthnInvalidToken: http.StatusUnauthorized,
	cserrors.CSAuthnExpiredToken: http.StatusUnauthorized,

	cserrors.CSAuthzDenied:      http.StatusForbidden,
	cserrors.CSAuthzRoleMissing: http.StatusForbidden,
	cserrors.CSAuthzResourceMis: http.StatusForbidden,
	cserrors.CSEgressDenied:     http.StatusForbidden,

	cserrors.CSNotFound:             http.StatusNotFound,
	cserrors.CSSignatureKeyNotFound: http.StatusNotFound,
	cserrors.CSSecretNotFound:       http.StatusNotFound,

	cserrors.CSMethodNotAllowed: http.StatusMethodNotAllowed,

	cserrors.CSAlreadyExists:       http.StatusConflict,
	cserrors.CSIdempotencyConflict: http.StatusConflict,
	cserrors.CSCodeQNotConnected:   http.StatusConflict,

	cserrors.CSActivationTTLExpired: http.StatusGone,

	cserrors.CSBundleTooLarge:   http.StatusRequestEntityTooLarge,
	cserrors.CSBodyTooLarge:     http.StatusRequestEntityTooLarge,
	cserrors.CSResultTooLarge:   http.StatusRequestEntityTooLarge,
	cserrors.CSLogLimitExceeded: http.StatusRequestEntityTooLarge,

	cserrors.CSImportNotFound:           http.StatusUnprocessableEntity,
	cserrors.CSWorkflowNonDeterministic: http.StatusUnprocessableEntity,

	cserrors.CSRateLimited:       http.StatusTooManyRequests,
	cserrors.CSTenantInflightLim: http.StatusTooManyRequests,
	cserrors.CSConcurrencyLimit:  http.StatusTooManyRequests,

	cserrors.CSRetryExhausted: http.StatusBadGateway,

	cserrors.CSIdentityUnavailable: http.StatusServiceUnavailable,
	cserrors.CSInvokerUnavailable:  http.StatusServiceUnavailable,
	cserrors.CSStorageUnavailable:  http.StatusServiceUnavailable,
	cserrors.CSCodeQUnavailable:    http.StatusServiceUnavailable,
	cserrors.CSSecretUnavailable:   http.StatusServiceUnavailable,
	cserrors.CSCadenceUnavailable:  http.StatusServiceUnavailable,

	cserrors.CSCodeQTimeout:   http.StatusGatewayTimeout,
	cserrors.CSRuntimeTimeout: http.StatusGatewayTimeout,
}

// StatusCode returns the HTTP status that answers an error with code: the
// one statuses lists for it, and 500 for every other code, the failures of
// the server (CS_INTERNAL, CS_STORAGE_WRITE_FAILED, CS_RUNTIME_EXCEPTION...).
func StatusCode(code cserrors.Code) int {
	if status, ok := statuses[code]; ok {
		return status
	}
	return http.StatusInternalServerError
}
