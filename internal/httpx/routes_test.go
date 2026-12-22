package httpx

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// What no route serves is answered in the error envelope: an unknown path
// with 404, a method the path does not serve with 405 and the methods it
// serves.
func TestAnswerUnroutedAnswersInTheEnvelope(t *testing.T) {
	r := chi.NewRouter()
	AnswerUnrouted(r, func(*http.Request) string { return "req_1" })
	r.Get("/things/{name}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Group(func(g chi.Router) {
		g.Use(func(next http.Handler) http.Handler { return next })
		g.Delete("/things/{name}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	})
	for _, c := range []struct {
		method, path string
		status       int
		code         cserrors.Code
		allow        string
	}{
		{http.MethodGet, "/nowhere", http.StatusNotFound, cserrors.CSNotFound, ""},
		{http.MethodPost, "/things/a", http.StatusMethodNotAllowed, cserrors.CSMethodNotAllowed, "GET, DELETE"},
		{"PROPFIND", "/things/a", http.StatusMethodNotAllowed, cserrors.CSMethodNotAllowed, "GET, DELETE"},
	} {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		env := decodeEnvelope(t, rec.Body.Bytes())
		if rec.Code != c.status || env.Error.Code != c.code || env.Error.RequestID != "req_1" || rec.Header().Get("Allow") != c.allow {
			t.Fatalf("%s %s = %d %s Allow %q, want %d %s Allow %q", c.method, c.path, rec.Code, rec.Body, rec.Header().Get("Allow"), c.status, c.code, c.allow)
		}
	}
}
