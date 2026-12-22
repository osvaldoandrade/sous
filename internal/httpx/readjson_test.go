package httpx

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

type request struct {
	Name   string `json:"name"`
	Config struct {
		TimeoutMS int `json:"timeout_ms"`
	} `json:"config"`
}

// A body that ReadJSON refuses is answered with the status of its fault, and
// names the field at fault when there is one.
func TestReadJSONRefusesABodyWithTheStatusOfItsFault(t *testing.T) {
	for _, c := range []struct {
		name, body string
		status     int
		code       cserrors.Code
		field      string
	}{
		{"an unknown field", `{"name":"a","colour":"red"}`, 400, cserrors.CSValidationFailed, "colour"},
		{"a value of the wrong type", `{"name":7}`, 400, cserrors.CSValidationFailed, "name"},
		{"a nested value of the wrong type", `{"config":{"timeout_ms":"soon"}}`, 400, cserrors.CSValidationFailed, "config.timeout_ms"},
		{"no body", ``, 400, cserrors.CSValidationFailed, ""},
		{"a body that is not JSON", `{"name":`, 400, cserrors.CSValidationFailed, ""},
		{"a body larger than the cap", `{"name":"` + strings.Repeat("a", MaxJSONBytes) + `"}`, 413, cserrors.CSBodyTooLarge, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var dst request
			err := ReadJSON(httptest.NewRequest(http.MethodPost, "/", strings.NewReader(c.body)), &dst)
			status, body := Encode(err, "req_1")
			env := decodeEnvelope(t, body)
			if status != c.status || env.Error.Code != c.code {
				t.Fatalf("ReadJSON = %v: answered %d %s, want %d %s", err, status, env.Error.Code, c.status, c.code)
			}
			switch {
			case c.field == "" && len(env.Error.Details) > 0:
				t.Fatalf("details %+v, want none", env.Error.Details)
			case c.field != "" && (len(env.Error.Details) != 1 || env.Error.Details[0].Field != c.field || env.Error.Details[0].Message == ""):
				t.Fatalf("details %+v, want the field %s", env.Error.Details, c.field)
			}
		})
	}
}

// An error that names the fields at fault reaches the client with them.
func TestEncodeCarriesTheFieldsAtFault(t *testing.T) {
	err := cserrors.Invalid("config.memory_mb", "must be at least 16").
		WithDetails(cserrors.FieldError{Field: "alias", Message: "is too long"})
	status, body := Encode(err, "req_1")
	env := decodeEnvelope(t, body)
	want := []FieldDetail{{Field: "config.memory_mb", Message: "must be at least 16"}, {Field: "alias", Message: "is too long"}}
	if status != 400 || len(env.Error.Details) != 2 || env.Error.Details[0] != want[0] || env.Error.Details[1] != want[1] {
		t.Fatalf("Encode = %d %s", status, body)
	}
	if strings.Contains(string(second(Encode(cserrors.New(cserrors.CSNotFound, "x"), ""))), "details") {
		t.Fatal("an error without fields at fault carries details")
	}
}
