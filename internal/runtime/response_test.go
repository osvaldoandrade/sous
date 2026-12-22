package runtime

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
)

// Numbers keep the digits they were written with, and every way a runtime
// may hand over a number makes the same status.
func TestResponseOfReadsEveryKindOfNumber(t *testing.T) {
	for _, status := range []any{201, int32(201), int64(201), float32(201), 201.0, json.Number("201"), json.Number("201.0")} {
		res, err := ResponseOf(map[string]any{"statusCode": status})
		if err != nil || res.StatusCode != http.StatusCreated {
			t.Errorf("statusCode %T(%v): %+v, %v", status, status, res, err)
		}
	}
	res, err := ResponseOfJSON([]byte(`{"price": 1.50, "big": 12345678901234567890}`))
	if err != nil || res.Body != `{"big":12345678901234567890,"price":1.50}` {
		t.Fatalf("%+v, %v", res, err)
	}
}

func TestResponseOfJSONRefusesWhatIsNotOneValue(t *testing.T) {
	for _, raw := range []string{"hits=3", `{"a":1} {"b":2}`, `{"a":`, "\x00"} {
		if _, err := ResponseOfJSON([]byte(raw)); !errors.Is(err, ErrResponseNotJSON) {
			t.Errorf("%q: %v, want ErrResponseNotJSON", raw, err)
		}
	}
	for _, raw := range []string{"", " \n\t"} {
		if res, err := ResponseOfJSON([]byte(raw)); err != nil || res.StatusCode != http.StatusOK || res.Body != "" {
			t.Errorf("%q: %+v, %v, want an empty 200", raw, res, err)
		}
	}
}

// A value JSON cannot hold fails as an answer that breaks the rule.
func TestAnAnswerThatIsNotJSONIsInvalid(t *testing.T) {
	_, err := ResponseOf(map[string]any{"n": func() {}})
	var invalid *Error
	if !errors.As(err, &invalid) || invalid.Type != ErrorTypeInvalidResponse {
		t.Fatalf("got %v", err)
	}
}

// Whatever a module or an interpreter answers, the rule decides without
// failing the process, and what it makes is a response or the error of an
// answer that breaks the rule.
func FuzzResponseOfJSON(f *testing.F) {
	for _, seed := range []string{
		`{"statusCode":200,"headers":{"a":"b"},"body":"x","isBase64Encoded":true}`,
		`{"statusCode":1e400}`, `{"statusCode":-0.0}`, `{"statusCode":"1"}`, `[1,2]`, `null`, `"x"`, `{"body":"x"}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		res, err := ResponseOfJSON(raw)
		var invalid *Error
		switch {
		case err == nil:
			if res == nil || res.Headers == nil {
				t.Fatalf("%q: no response", raw)
			}
		case errors.Is(err, ErrResponseNotJSON):
		case errors.As(err, &invalid) && invalid.Type == ErrorTypeInvalidResponse:
		default:
			t.Fatalf("%q: %v", raw, err)
		}
	})
}
