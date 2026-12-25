package control

import (
	"net/http"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/schedules"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

func (s *server) createSchedule(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:schedule:create")
	if !ok {
		return
	}
	var req api.CreateScheduleRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	rec, err := s.scheduleService().Create(r.Context(), tenant, namespace, scheduleRequest(req))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, scheduleOf(rec))
}

// updateSchedule replaces the rule, the overlap policy, the function and the
// payload of a schedule.
func (s *server) updateSchedule(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:schedule:update")
	if !ok {
		return
	}
	var req api.UpdateScheduleRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	rec, err := s.scheduleService().Update(r.Context(), tenant, namespace, name, schedules.Request{
		EverySeconds:  req.EverySeconds,
		OverlapPolicy: req.OverlapPolicy,
		Ref:           refToDomain(req.Ref),
		Payload:       req.Payload,
		Kind:          req.Kind,
		Cron:          req.Cron,
		TZ:            req.TZ,
		JitterMs:      req.JitterMs,
	})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, scheduleOf(rec))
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
	w.WriteHeader(http.StatusNoContent)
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
