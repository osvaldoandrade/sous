package control

// Audit replay endpoint for cs-control. The wire contract is documented
// in wiki/Operators-Observability.md ("Audit") and wiki/Enabled-Services-Tikti-IAM.md
// ("Resource x action matrix": cs:audit:read).
//
// Tenant scoping is enforced by the existing authorize() helper which
// rejects principals whose Tikti tenant claim does not match the URL
// tenant. The history itself is kept by the Recorder of internal/app/audit.

import (
	"cmp"
	"context"
	"net/http"

	appaudit "github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/observability"
)

func (s *server) getAuditHistory(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:audit:read")
	if !ok {
		return
	}
	q := r.URL.Query()
	page, pageErr := pageOf(r)
	since, sinceErr := millisOf("since", q.Get("since"))
	if err := cmp.Or(pageErr, sinceErr); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	history, err := s.auditHistory().Page(r.Context(), tenant, appaudit.Query{
		SinceMS: since, Actor: q.Get("actor"), Action: q.Get("action"), Page: page,
	})
	writeList(w, r, listOf(history.Events, auditEventOf, history.Next), err)
}

// auditHistory is the use case of the audit history endpoint, over the
// history the recorder keeps.
func (s *server) auditHistory() *appaudit.History {
	if s.recorder == nil {
		return appaudit.NewHistory(nil)
	}
	return appaudit.NewHistory(s.recorder)
}

// auditTrail is the audit log of the use cases. It records a change as made
// by the principal of the request whose context comes with it, and does
// what auditAfterCommit does for the handlers that record their own.
type auditTrail struct {
	recorder *audit.Recorder
}

// trail is the audit log the use cases record their changes in.
func (s *server) trail() appaudit.Trail {
	return auditTrail{recorder: s.recorder}
}

// Committed records the change with outcome success. The tenant of the
// principal names the tenant of the event, as in auditAfterCommit.
func (t auditTrail) Committed(ctx context.Context, c appaudit.Change) {
	if t.recorder == nil {
		return
	}
	principal, _ := authz.PrincipalFromContext(ctx)
	tenant := c.Tenant
	if principal.Tenant != "" {
		tenant = principal.Tenant
	}
	event := audit.NewEvent(tenant, principal.Sub, c.Action, c.Resource, audit.OutcomeSuccess)
	event.RequestID = observability.RequestIDFromContext(ctx)
	event.Detail = c.Detail
	_ = t.recorder.AfterCommit(ctx, event)
}
