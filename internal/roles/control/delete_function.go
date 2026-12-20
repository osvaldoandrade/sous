package control

import (
	"context"
	"net/http"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/httpx"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

// deleteFunction stops a function everywhere and frees its name; see
// functions.Service.Delete.
func (s *server) deleteFunction(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:delete")
	if !ok {
		return
	}
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	removed, err := s.functionService().Delete(r.Context(), id)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.delete", functionURN(id), deleteDetail(removed))
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusDeleted})
}

// deleteDetail is the audit detail of a delete: what it removed besides the
// function, nil when nothing.
func deleteDetail(r functions.Removed) map[string]any {
	detail := map[string]any{}
	for key, names := range map[string][]string{"schedules": r.Schedules, "subscriptions": r.Subscriptions, "worker_bindings": r.WorkerBindings} {
		if len(names) > 0 {
			detail[key] = names
		}
	}
	if len(detail) == 0 {
		return nil
	}
	return detail
}

// unschedule stops the ticks of a deleted schedule on the queue. If the queue
// cannot be told now, the next tick finds no record and removes the rule, and
// so does the reconciliation.
func (s *server) unschedule(ctx context.Context, tenant, namespace, name string) {
	if err := s.broker.DeleteSchedule(ctx, cronpkg.QueueName(tenant, namespace, name)); err != nil {
		s.logger.Warn(ctx, "the queue still produces the ticks of a deleted schedule: "+err.Error())
	}
}
