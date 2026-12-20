package control

// Audit replay endpoint for cs-control. The wire contract is documented
// in wiki/Operators-Observability.md ("Audit") and wiki/Enabled-Services-Tikti-IAM.md
// ("Resource x action matrix": cs:audit:read).
//
// Tenant scoping is enforced by the existing authorize() helper which
// rejects principals whose Tikti tenant claim does not match the URL
// tenant. The history itself is kept by the Recorder of internal/app/audit.

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	appaudit "github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

func (s *server) getAuditHistory(w http.ResponseWriter, r *http.Request) {
	_, _, _, _, ok := s.authorize(w, r, "cs:audit:read")
	if !ok {
		return
	}
	q := r.URL.Query()
	events, err := s.auditHistory().Page(r.Context(), chi.URLParam(r, "tenant"), appaudit.Query{
		SinceMS: parseInt64Query(q.Get("since"), 0),
		Actor:   q.Get("actor"),
		Action:  q.Get("action"),
		Limit:   parseInt(q.Get("limit"), 0),
	})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"events": events})
}

// auditHistory is the use case of the audit history endpoint, over the
// history the recorder keeps.
func (s *server) auditHistory() *appaudit.History {
	if s.recorder == nil {
		return appaudit.NewHistory(nil)
	}
	return appaudit.NewHistory(s.recorder)
}

// parseInt64Query parses a query-string int64, returning fallback for
// empty or invalid input.
func parseInt64Query(v string, fallback int64) int64 {
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}
