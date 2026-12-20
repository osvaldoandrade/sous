package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// MaxJSONBytes is the largest JSON request body ReadJSON reads: 32 MiB.
const MaxJSONBytes = 32 << 20

// ReadJSON decodes the JSON body of r into dst. Its errors are ready to be
// answered with WriteHTTP: a body larger than MaxJSONBytes is 413
// CS_BODY_TOO_LARGE, and one that is empty, is not JSON, has a field dst does
// not have or a value of the wrong type is 400 CS_VALIDATION_FAILED, whose
// details name the field at fault when there is one.
func ReadJSON(r *http.Request, dst any) error {
	defer func() { _ = r.Body.Close() }()
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, MaxJSONBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return decodeError(err)
	}
	return nil
}

// decodeError is the error that answers a body ReadJSON could not decode.
func decodeError(err error) error {
	var tooLarge *http.MaxBytesError
	var wrongType *json.UnmarshalTypeError
	var syntax *json.SyntaxError
	switch {
	case errors.As(err, &tooLarge):
		return cserrors.Wrap(cserrors.CSBodyTooLarge, fmt.Sprintf("the request body is larger than %d bytes", tooLarge.Limit), err)
	case errors.Is(err, io.EOF):
		return cserrors.Wrap(cserrors.CSValidationFailed, "the request body is empty; it must be a JSON object", err)
	case errors.As(err, &wrongType) && wrongType.Field != "":
		return fieldError(wrongType.Field, "must be "+kindOf(wrongType), err)
	case errors.As(err, &syntax), errors.Is(err, io.ErrUnexpectedEOF):
		return cserrors.Wrap(cserrors.CSValidationFailed, "the request body is not valid JSON", err)
	}
	if field, ok := unknownField(err); ok {
		return fieldError(field, "is not a field of this request", err)
	}
	return cserrors.Wrap(cserrors.CSValidationFailed, "the request body is not valid", err)
}

// fieldError is the error of a body whose field is at fault.
func fieldError(field, message string, cause error) error {
	invalid := cserrors.Invalid(field, message)
	invalid.Cause = cause
	return invalid
}

// kindOf names the JSON kind that the field of a type error takes.
func kindOf(e *json.UnmarshalTypeError) string {
	switch kind := e.Type.Kind(); {
	case kind == reflect.String:
		return "a string"
	case kind == reflect.Bool:
		return "a boolean"
	case kind == reflect.Slice, kind == reflect.Array:
		return "an array"
	case kind == reflect.Map, kind == reflect.Struct:
		return "an object"
	case kind >= reflect.Int && kind <= reflect.Uint64:
		return "an integer"
	case kind == reflect.Float32, kind == reflect.Float64:
		return "a number"
	}
	return "of another type"
}

// unknownField returns the field that the decoder refused because dst does
// not have it. encoding/json reports it in the text of its error alone, so
// the name is read from there; the status does not depend on it.
func unknownField(err error) (string, bool) {
	quoted, ok := strings.CutPrefix(err.Error(), "json: unknown field ")
	if !ok {
		return "", false
	}
	field, unquoteErr := strconv.Unquote(quoted)
	return field, unquoteErr == nil
}

// WriteJSON answers a request with status and payload as JSON.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
