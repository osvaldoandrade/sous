// Package httpx holds what the HTTP handlers of the roles share: the error
// envelope every failed request is answered with, the status each error code
// carries, and JSON bodies.
package httpx

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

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
