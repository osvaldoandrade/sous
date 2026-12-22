package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// The answers of the gateway's own routes keep the bytes clients read. The
// other routes answer with what the function returns, or with the error
// envelope.
func TestTheHealthAnswersKeepTheirWireFormat(t *testing.T) {
	router := openAPIRouter(t)
	for path, want := range map[string]string{
		"/healthz": "{\"status\":\"ok\"}\n",
		"/readyz":  "{\"status\":\"ready\"}\n",
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" || rec.Body.String() != want {
			t.Errorf("GET %s: %d %q %q, want 200 application/json %q", path, rec.Code, rec.Header().Get("Content-Type"), rec.Body.String(), want)
		}
	}
}
