package httpx

import (
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func TestStatusCodeMappings(t *testing.T) {
	tests := []struct {
		code cserrors.Code
		want int
	}{
		{cserrors.CSAuthnMissingToken, 401},
		{cserrors.CSAuthnInvalidToken, 401},
		{cserrors.CSAuthnExpiredToken, 401},
		{cserrors.CSAuthzDenied, 403},
		{cserrors.CSAuthzRoleMissing, 403},
		{cserrors.CSAuthzResourceMis, 403},
		{cserrors.CSValidationFailed, 400},
		{cserrors.CSValidationManifest, 400},
		{cserrors.CSValidationBundle, 400},
		{cserrors.CSValidationName, 400},
		{cserrors.CSValidationUnsupportedCodec, 400},
		{cserrors.CSBundleTooLarge, 413},
		{cserrors.CSBodyTooLarge, 413},
		{cserrors.CSResultTooLarge, 413},
		{cserrors.CSLogLimitExceeded, 413},
		{cserrors.CSRateLimited, 429},
		{cserrors.CSTenantInflightLim, 429},
		{cserrors.CSIdempotencyConflict, 409},
		{cserrors.CSActivationTTLExpired, 410},
		{cserrors.CSStorageUnavailable, 503},
		{cserrors.CSCodeQTimeout, 504},
		{cserrors.CSRuntimeException, 500},
		{cserrors.CSRuntimeUnsupported, 400},
		{cserrors.CSRetryExhausted, 502},
		{cserrors.CSImportNotFound, 422},
		{cserrors.CSWorkflowNonDeterministic, 422},
		{cserrors.CSEgressDenied, 403},
		{cserrors.CSAlreadyExists, 409},
		{cserrors.CSMethodNotAllowed, 405},
		{cserrors.CSRuntimeTimeout, 504},
		{cserrors.CSNotFound, 404},
		{cserrors.CSInternal, 500},
		{cserrors.CSCodeQUnavailable, 503},
		{cserrors.CSCadenceUnavailable, 503},
		{cserrors.CSCadenceQueryFailed, 500},
		{cserrors.CSCadenceWorkflowFailed, 500},
	}
	for _, tc := range tests {
		if got := StatusCode(tc.code); got != tc.want {
			t.Fatalf("code %s got %d want %d", tc.code, got, tc.want)
		}
	}
}
