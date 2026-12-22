package control

import (
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/app/publish"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/httpx/idempotent"
)

// idempotencyTTL is how long the control plane keeps the answer of a request
// with an Idempotency-Key.
const idempotencyTTL = 24 * time.Hour

// idempotencyGrace is how long past the time a request may take its key stays
// held when the process that ran it stopped.
const idempotencyGrace = 30 * time.Second

// idempotent makes the POST and PUT requests of the control plane that carry
// an Idempotency-Key take effect once (see internal/httpx/idempotent). It
// runs after the caller was authenticated.
func (s *server) idempotent() func(http.Handler) http.Handler {
	opts := idempotent.Options{
		Store:     s.store.Idempotency(),
		TTL:       idempotencyTTL,
		Hold:      s.idempotencyHold,
		Scope:     callerScope,
		Exempt:    answersAPrivateKey,
		RequestID: requestID,
	}
	if s.logger != nil {
		opts.Logger = s.logger
	}
	return idempotent.Middleware(opts)
}

// idempotencyHold is how long a request may hold its key: a call that waits
// for its function as long as the longest a function may run, and any other
// request as long as the server writes an answer.
func (s *server) idempotencyHold(r *http.Request) time.Duration {
	hold := s.cfg.ControlTimeouts().Write + idempotencyGrace
	if strings.HasSuffix(r.URL.Path, ":invoke") {
		hold += publish.MaxTimeoutMS * time.Millisecond
	}
	return hold
}

// callerScope names the caller of a request: the tenant of the path and the
// subject of its token.
func callerScope(r *http.Request) []string {
	principal, _ := authz.PrincipalFromContext(r.Context())
	return []string{chi.URLParam(r, "tenant"), principal.Sub}
}

// answersAPrivateKey picks the rotation of a signing key, whose answer holds
// the private key: the control plane never stores it, so the rotation does
// not honour an Idempotency-Key.
func answersAPrivateKey(r *http.Request) bool {
	return strings.HasSuffix(r.URL.Path, "/signing-keys/rotate")
}
