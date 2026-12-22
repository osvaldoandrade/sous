package httpx

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A handler that panics is a failure of the server: 500 CS_INTERNAL in the
// envelope, with the request's ID and without the panic's text.
func TestAPanicIsAnsweredAsAnInternalError(t *testing.T) {
	handler := Recover(func(*http.Request) string { return "req_9" })(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("the secret detail of a bug")
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/x", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	var env ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("the body is not the envelope: %v: %s", err, rec.Body)
	}
	if env.Error.Code != cserrors.CSInternal || env.Error.RequestID != "req_9" {
		t.Fatalf("envelope = %+v", env.Error)
	}
	if strings.Contains(rec.Body.String(), "secret detail") {
		t.Fatalf("the panic reached the client: %s", rec.Body)
	}
}

// An aborted handler is left to net/http, which ends the connection.
func TestAnAbortedHandlerIsLetThrough(t *testing.T) {
	handler := Recover(func(*http.Request) string { return "" })(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		rec := recover()
		if err, ok := rec.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
			t.Fatalf("recovered %v, want http.ErrAbortHandler", rec)
		}
	}()
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
}
