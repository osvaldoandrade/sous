package control

import (
	"net/http"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/schedules"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

func (s *server) createSchedule(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:schedule:create")
	if !ok {
		return
	}
	var req api.CreateScheduleRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	rec, err := s.scheduleService().Create(r.Context(), tenant, namespace, scheduleRequest(req))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, scheduleOf(rec))
}

func (s *server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:schedule:delete")
	if !ok {
		return
	}
	if err := s.scheduleService().Delete(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusDeleted})
}

// scheduleRequest is the request of the schedules use case for the body of
// POST .../schedules.
func scheduleRequest(req api.CreateScheduleRequest) schedules.Request {
	return schedules.Request{
		Name:          req.Name,
		EverySeconds:  req.EverySeconds,
		OverlapPolicy: req.OverlapPolicy,
		Ref:           refToDomain(req.Ref),
		Payload:       req.Payload,
		Kind:          req.Kind,
		Cron:          req.Cron,
		TZ:            req.TZ,
		JitterMs:      req.JitterMs,
	}
}
