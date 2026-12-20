package httpx

import (
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// routeMethods are the methods a router is asked about to tell a client
// which ones a path serves.
var routeMethods = []string{
	http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
	http.MethodPatch, http.MethodDelete, http.MethodOptions,
}

// AnswerUnrouted makes router answer in the error envelope what none of its
// routes serves: a path that no route has with 404 CS_NOT_FOUND, and a
// method that the routes of the path do not serve with 405
// CS_METHOD_NOT_ALLOWED, whose Allow header lists the methods they serve.
// requestID gives the ID a request is answered with. Call it before the
// routes are added, so that the groups of router inherit it.
func AnswerUnrouted(router chi.Router, requestID func(*http.Request) string) {
	router.NotFound(func(w http.ResponseWriter, r *http.Request) {
		WriteHTTP(w, cserrors.New(cserrors.CSNotFound, "no route has the path "+r.URL.Path), requestID(r))
	})
	router.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		allowed := allowedMethods(router, r.URL.Path)
		if len(allowed) > 0 {
			w.Header().Set("Allow", strings.Join(allowed, ", "))
		}
		WriteHTTP(w, cserrors.New(cserrors.CSMethodNotAllowed, "the path "+r.URL.Path+" does not serve the method "+r.Method), requestID(r))
	})
}

// allowedMethods are the methods that the routes of router serve path with.
func allowedMethods(router chi.Routes, path string) []string {
	var allowed []string
	for _, method := range routeMethods {
		if router.Match(chi.NewRouteContext(), method, path) {
			allowed = append(allowed, method)
		}
	}
	return allowed
}
