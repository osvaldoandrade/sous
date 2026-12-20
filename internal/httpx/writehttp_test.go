package httpx

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func TestEncodeAndWriteHTTP(t *testing.T) {
	status, body := Encode(cserrors.New(cserrors.CSAuthzDenied, "denied"), "req_1")
	if status != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", status)
	}
	var env ErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("failed to decode envelope: %v", err)
	}
	if env.Error.Code != cserrors.CSAuthzDenied || env.Error.RequestID != "req_1" {
		t.Fatalf("unexpected envelope: %+v", env)
	}

	w := httptest.NewRecorder()
	WriteHTTP(w, cserrors.New(cserrors.CSCodeQTimeout, "timed out"), "req_3")
	if w.Code != http.StatusGatewayTimeout {
		t.Fatalf("WriteHTTP status = %d, want 504", w.Code)
	}
	if got := w.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatalf("WriteHTTP body is not valid JSON: %v", err)
	}
	if env.Error.RequestID != "req_3" {
		t.Fatalf("WriteHTTP request_id = %q, want req_3", env.Error.RequestID)
	}
}
