package errors

import "testing"

func TestStatusCodeMappings(t *testing.T) {
	tests := []struct {
		code Code
		want int
	}{
		{CSAuthnMissingToken, 401},
		{CSAuthnInvalidToken, 401},
		{CSAuthnExpiredToken, 401},
		{CSAuthzDenied, 403},
		{CSAuthzRoleMissing, 403},
		{CSAuthzResourceMis, 403},
		{CSValidationFailed, 400},
		{CSValidationManifest, 400},
		{CSValidationBundle, 400},
		{CSValidationName, 400},
		{CSValidationUnsupportedCodec, 400},
		{CSBundleTooLarge, 413},
		{CSBodyTooLarge, 413},
		{CSResultTooLarge, 413},
		{CSLogLimitExceeded, 413},
		{CSRateLimited, 429},
		{CSTenantInflightLim, 429},
		{CSIdempotencyConflict, 409},
		{CSActivationTTLExpired, 410},
		{CSStorageUnavailable, 503},
		{CSCodeQTimeout, 504},
		{CSRuntimeException, 500},
		{CSRuntimeUnsupported, 400},
		{CSRetryExhausted, 502},
		{CSImportNotFound, 422},
		{CSWorkflowNonDeterministic, 422},
		{CSEgressDenied, 403},
	}
	for _, tc := range tests {
		if got := StatusCode(tc.code); got != tc.want {
			t.Fatalf("code %s got %d want %d", tc.code, got, tc.want)
		}
	}
}
