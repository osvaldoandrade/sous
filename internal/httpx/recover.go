package httpx

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
)

// Recover returns the middleware that answers a request whose handler
// panicked with 500 CS_INTERNAL in the error envelope, as any other failure
// of the server, and logs the panic with its stack. requestID gives the ID
// the request is answered and logged with. A handler that aborts with
// http.ErrAbortHandler is let through, as net/http expects.
func Recover(requestID func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				if err, ok := rec.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(rec)
				}
				id := requestID(r)
				slog.Error("a handler panicked", "request_id", id, "panic", rec, "stack", string(debug.Stack()))
				WriteHTTP(w, fmt.Errorf("a handler panicked: %v", rec), id)
			}()
			next.ServeHTTP(w, r)
		})
	}
}
