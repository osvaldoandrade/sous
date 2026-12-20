// Package httpx holds what the HTTP handlers of the roles share: the error
// envelope every failed request is answered with, the status each error code
// carries, and JSON bodies.
package httpx

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// StatusCode returns the HTTP status that answers an error with code: the
// status listed for the code, or else the one its family carries (401 for
// CS_AUTHN_*, 403 for CS_AUTHZ_*, 400 for CS_VALIDATION_*, 503 for codes
// ending in _UNAVAILABLE), and 500 for any other.
func StatusCode(code cserrors.Code) int {
	switch code {
	case cserrors.CSBundleTooLarge, cserrors.CSBodyTooLarge, cserrors.CSResultTooLarge, cserrors.CSLogLimitExceeded:
		return http.StatusRequestEntityTooLarge // 413
	case cserrors.CSRateLimited, cserrors.CSTenantInflightLim, cserrors.CSConcurrencyLimit:
		return http.StatusTooManyRequests // 429
	case cserrors.CSIdempotencyConflict, cserrors.CSAlreadyExists, cserrors.CSCodeQNotConnected:
		return http.StatusConflict // 409
	case cserrors.CSActivationTTLExpired:
		return http.StatusGone // 410
	case cserrors.CSCodeQTimeout, cserrors.CSRuntimeTimeout:
		return http.StatusGatewayTimeout // 504
	case cserrors.CSMethodNotAllowed:
		return http.StatusMethodNotAllowed // 405
	case cserrors.CSRuntimeUnsupported:
		return http.StatusBadRequest // 400
	case cserrors.CSRetryExhausted:
		return http.StatusBadGateway // 502
	case cserrors.CSImportNotFound:
		return http.StatusUnprocessableEntity // 422
	case cserrors.CSWorkflowNonDeterministic:
		return http.StatusUnprocessableEntity // 422
	case cserrors.CSSecretNotFound:
		return http.StatusNotFound // 404
	case cserrors.CSEgressDenied:
		return http.StatusForbidden // 403
	case cserrors.CSSignatureMissing, cserrors.CSSignatureInvalid:
		return http.StatusBadRequest // 400
	case cserrors.CSSignatureKeyNotFound, cserrors.CSNotFound:
		return http.StatusNotFound // 404
	case cserrors.CSInternal:
		return http.StatusInternalServerError // 500
	default:
		return familyStatus(code)
	}
}

// familyStatus is the status of a code that StatusCode does not list.
func familyStatus(code cserrors.Code) int {
	switch {
	case strings.HasPrefix(string(code), "CS_AUTHN_"):
		return http.StatusUnauthorized
	case strings.HasPrefix(string(code), "CS_AUTHZ_"):
		return http.StatusForbidden
	case strings.HasPrefix(string(code), "CS_VALIDATION_"):
		return http.StatusBadRequest
	case strings.HasSuffix(string(code), "_UNAVAILABLE"):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// ErrorEnvelope is the body of every error answer: {"error": {code,
// message, request_id, details}}. It is api.ErrorEnvelope with the codes of
// the server.
type ErrorEnvelope struct {
	Error struct {
		Code      cserrors.Code `json:"code"`
		Message   string        `json:"message"`
		RequestID string        `json:"request_id,omitempty"`
		Details   []FieldDetail `json:"details,omitempty"`
	} `json:"error"`
}

// FieldDetail is a field of the request at fault, as an error answer names
// it (api.ErrorDetail).
type FieldDetail struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// internalMessage is all a client learns of a failure of the server.
const internalMessage = "the server failed to handle the request"

// Encode returns the HTTP status and the error envelope that answer err. A
// *cserrors.CSError anywhere in err's chain gives the code, the message and
// the fields at fault. Any other
// error is a failure of the server: it is answered 500 CS_INTERNAL with a
// generic message. The text of a failure of the server, which may name hosts,
// files or queries, is never sent: it goes to the log, under the request ID.
// The request ID that err carries wins over requestID. Encode does not change
// err, which may be shared.
func Encode(err error, requestID string) (int, []byte) {
	env := ErrorEnvelope{}
	env.Error.Code, env.Error.Message, env.Error.RequestID = cserrors.CSInternal, internalMessage, requestID
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		env.Error.Code, env.Error.Message = csErr.Code, csErr.Message
		if csErr.RequestID != "" {
			env.Error.RequestID = csErr.RequestID
		}
		for _, d := range csErr.Details {
			env.Error.Details = append(env.Error.Details, FieldDetail(d))
		}
	}
	if env.Error.Code == cserrors.CSInternal {
		slog.Error("a request failed in the server", "request_id", env.Error.RequestID, "error", err)
	}
	b, marshalErr := json.Marshal(env)
	if marshalErr != nil {
		return http.StatusInternalServerError, []byte(`{"error":{"code":"CS_INTERNAL","message":"failed to encode the error"}}`)
	}
	return StatusCode(env.Error.Code), b
}

// WriteHTTP answers a request with the status and the envelope of err (see
// Encode).
func WriteHTTP(w http.ResponseWriter, err error, requestID string) {
	status, body := Encode(err, requestID)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
