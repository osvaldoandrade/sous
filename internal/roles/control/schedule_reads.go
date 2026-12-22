package control

import (
	"net/http"

	"github.com/osvaldoandrade/sous/internal/app/schedules"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// scheduleReads reads the schedules of the server's storage.
func (s *server) scheduleReads() *schedules.Reads {
	return schedules.NewReads(s.store)
}

func (s *server) listSchedules(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:schedule:read")
	if !ok {
		return
	}
	page, err := pageOf(r)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	items, next, err := s.scheduleReads().List(r.Context(), tenant, namespace, page)
	writeList(w, r, listOf(items, scheduleOf, next), err)
}

func (s *server) getSchedule(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:schedule:read")
	if !ok {
		return
	}
	rec, err := s.scheduleReads().Get(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, scheduleOf(rec))
}
