package control

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

func decodeEnvelope(t *testing.T, raw []byte) httpx.ErrorEnvelope {
	t.Helper()
	var env httpx.ErrorEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("the body is not the error envelope: %v: %s", err, raw)
	}
	return env
}

// A path that no route has, and a method that the routes of a path do not
// serve, are answered in the error envelope, without a token.
func TestTheControlPlaneAnswersWhatNoRouteServesInTheEnvelope(t *testing.T) {
	for _, c := range []struct {
		method, path string
		status       int
		code         cserrors.Code
		allow        string
	}{
		{http.MethodGet, "/v1/nowhere", http.StatusNotFound, cserrors.CSNotFound, ""},
		{http.MethodPost, "/healthz", http.StatusMethodNotAllowed, cserrors.CSMethodNotAllowed, "GET"},
		{http.MethodPatch, "/v1/tenants/t_abc123/namespaces/ns1/functions/fn1", http.StatusMethodNotAllowed, cserrors.CSMethodNotAllowed, "GET, DELETE"},
	} {
		rec := serveAsAdmin(&testutil.FakePersistence{}, c.method, c.path, "")
		env := decodeEnvelope(t, rec.Body.Bytes())
		if rec.Code != c.status || env.Error.Code != c.code || rec.Header().Get("Allow") != c.allow || rec.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("%s %s = %d %s, Allow %q, want %d %s, Allow %q", c.method, c.path, rec.Code, rec.Body, rec.Header().Get("Allow"), c.status, c.code, c.allow)
		}
	}
}

// An invalid request names the field at fault, and a body above the cap is
// refused as too large rather than read in part.
func TestAnInvalidBodyIsAnsweredWithItsFault(t *testing.T) {
	const functions = "/v1/tenants/t_abc123/namespaces/ns1/functions"
	for _, c := range []struct {
		name, body string
		status     int
		code       cserrors.Code
		field      string
	}{
		{"an unknown field", `{"name":"fn1","colour":"red"}`, 400, cserrors.CSValidationFailed, "colour"},
		{"a field of the wrong type", `{"name":["fn1"]}`, 400, cserrors.CSValidationFailed, "name"},
		{"a name that breaks the rule", `{"name":"No"}`, 400, cserrors.CSValidationName, "name"},
		{"a body above the cap", `{"name":"` + strings.Repeat("a", httpx.MaxJSONBytes) + `"}`, 413, cserrors.CSBodyTooLarge, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec := serveAsAdmin(&testutil.FakePersistence{}, http.MethodPost, functions, c.body)
			env := decodeEnvelope(t, rec.Body.Bytes())
			if rec.Code != c.status || env.Error.Code != c.code {
				t.Fatalf("POST %s = %d %s, want %d %s", functions, rec.Code, env.Error.Code, c.status, c.code)
			}
			if c.field != "" && (len(env.Error.Details) != 1 || env.Error.Details[0].Field != c.field) {
				t.Fatalf("details %+v, want the field %s", env.Error.Details, c.field)
			}
		})
	}
}

// A function that does not end by its deadline is a timeout of the gateway
// for a caller that waited, 504, which names its activation. A function that
// failed otherwise is still its outcome.
func TestATimedOutSynchronousCallIsAGatewayTimeout(t *testing.T) {
	a := newInvokeAPI(t)
	a.answer = func(req domain.InvocationRequest) (domain.InvocationResult, error) {
		return domain.InvocationResult{
			ActivationID: req.ActivationID, RequestID: req.RequestID, Status: domain.StatusTimeout,
			Error: &domain.InvocationError{Type: "Timeout", Message: "runtime timeout"},
		}, nil
	}
	status, _, answer := a.call(map[string]any{"ref": map[string]any{"alias": "prod"}})
	body, _ := answer["error"].(map[string]any)
	if status != http.StatusGatewayTimeout || body["code"] != string(cserrors.CSRuntimeTimeout) || !strings.Contains(body["message"].(string), a.invoked[0].ActivationID) {
		t.Fatalf("a timed out call: %d %v", status, answer)
	}

	a.answer = func(req domain.InvocationRequest) (domain.InvocationResult, error) {
		return domain.InvocationResult{ActivationID: req.ActivationID, Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "boom"}}, nil
	}
	if status, _, answer := a.call(map[string]any{"ref": map[string]any{"alias": "prod"}}); status != http.StatusOK || answer["status"] != "error" {
		t.Fatalf("a failed call: %d %v", status, answer)
	}
}
