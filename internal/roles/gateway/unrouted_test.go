package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// A path that no route has, and a method that the routes of a path do not
// serve, are answered in the error envelope.
func TestTheGatewayAnswersWhatNoRouteServesInTheEnvelope(t *testing.T) {
	router := openAPIRouter(t)
	for _, c := range []struct {
		method, path string
		status       int
		code         cserrors.Code
		allow        string
	}{
		{http.MethodGet, "/v1/nowhere", http.StatusNotFound, cserrors.CSNotFound, ""},
		{http.MethodDelete, "/readyz", http.StatusMethodNotAllowed, cserrors.CSMethodNotAllowed, "GET"},
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		var env httpx.ErrorEnvelope
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || rec.Code != c.status || env.Error.Code != c.code || rec.Header().Get("Allow") != c.allow {
			t.Fatalf("%s %s = %d %s, Allow %q, want %d %s, Allow %q", c.method, c.path, rec.Code, rec.Body, rec.Header().Get("Allow"), c.status, c.code, c.allow)
		}
	}
}
