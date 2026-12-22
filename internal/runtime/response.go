package runtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ErrorTypeInvalidResponse is the error type of a function whose answer is
// not a response the platform can send: see ResponseOf.
const ErrorTypeInvalidResponse = "ValidationError"

// ErrResponseNotJSON is what ResponseOfJSON fails with when the answer is
// not one JSON value. Each runtime that gets its answer as bytes decides
// what such bytes mean.
var ErrResponseNotJSON = errors.New("the answer is not JSON")

// ResponseOf is the response a function makes by answering value, by the
// rule of the host contract (spec/cs.host.v1.json), the same in every
// runtime:
//
//   - nothing, nil, answers 200 with no body;
//   - a map whose statusCode is a number is an HTTP response: its
//     statusCode, headers (strings), body (a string) and isBase64Encoded (a
//     boolean); its other fields are dropped;
//   - any other value answers 200 with the value as JSON, and the header
//     content-type: application/json.
//
// An answer that breaks the rule fails with an Error of type
// ErrorTypeInvalidResponse. value is what a runtime decoded: the export of
// a JavaScript value, or a document decoded from JSON (see ResponseOfJSON).
func ResponseOf(value any) (*domain.FunctionResponse, error) {
	if value == nil {
		return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{}}, nil
	}
	if fields, ok := value.(map[string]any); ok {
		if status, isNumber := fields["statusCode"]; isNumber && numeric(status) {
			return httpResponse(fields)
		}
	}
	body, err := json.Marshal(value)
	if err != nil {
		return nil, invalidResponse("the answer cannot be encoded as JSON: %v", err)
	}
	return &domain.FunctionResponse{StatusCode: 200, Headers: map[string]string{"content-type": "application/json"}, Body: string(body)}, nil
}

// ResponseOfJSON is ResponseOf of the JSON document raw: one value, or
// nothing when raw holds only spaces. Numbers keep the digits they were
// written with. Bytes that are not one JSON value fail with
// ErrResponseNotJSON.
func ResponseOfJSON(raw []byte) (*domain.FunctionResponse, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ResponseOf(nil)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrResponseNotJSON, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: more than one value", ErrResponseNotJSON)
	}
	return ResponseOf(value)
}

// httpResponse reads the fields of an answer that is an HTTP response.
func httpResponse(fields map[string]any) (*domain.FunctionResponse, error) {
	status, ok := integer(fields["statusCode"])
	if !ok {
		return nil, invalidResponse("statusCode must be an integer, not %v", fields["statusCode"])
	}
	res := &domain.FunctionResponse{StatusCode: status, Headers: map[string]string{}}
	switch headers := fields["headers"].(type) {
	case nil:
	case map[string]any:
		for name, v := range headers {
			text, ok := v.(string)
			if !ok {
				return nil, invalidResponse("the value of the header %q must be a string", name)
			}
			res.Headers[name] = text
		}
	case map[string]string:
		for name, text := range headers {
			res.Headers[name] = text
		}
	default:
		return nil, invalidResponse("headers must be an object of strings")
	}
	switch body := fields["body"].(type) {
	case nil:
	case string:
		res.Body = body
	default:
		return nil, invalidResponse("body must be a string; encode it first, as JSON for example")
	}
	switch encoded := fields["isBase64Encoded"].(type) {
	case nil:
	case bool:
		res.IsBase64Encoded = encoded
	default:
		return nil, invalidResponse("isBase64Encoded must be a boolean")
	}
	if err := domain.ValidateResultShape(res); err != nil {
		return nil, invalidResponse("%v", err)
	}
	return res, nil
}

// numeric reports whether v is a number, as goja exports one or JSON
// decodes one.
func numeric(v any) bool {
	switch v.(type) {
	case int, int32, int64, float32, float64, json.Number:
		return true
	}
	return false
}

// integer is the number v as an int, when it is a whole number of at most
// 32 bits.
func integer(v any) (int, bool) {
	var f float64
	switch n := v.(type) {
	case int:
		f = float64(n)
	case int32:
		f = float64(n)
	case int64:
		f = float64(n)
	case float32:
		f = float64(n)
	case float64:
		f = n
	case json.Number:
		parsed, err := n.Float64()
		if err != nil {
			return 0, false
		}
		f = parsed
	default:
		return 0, false
	}
	if f != math.Trunc(f) || f < math.MinInt32 || f > math.MaxInt32 {
		return 0, false
	}
	return int(f), true
}

// invalidResponse is the failure of a function whose answer breaks the
// response rule.
func invalidResponse(format string, args ...any) error {
	return &Error{Code: cserrors.CSRuntimeException, Type: ErrorTypeInvalidResponse, Err: fmt.Errorf(format, args...)}
}
