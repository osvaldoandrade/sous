package control

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

func (s *server) createWorkerBinding(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:cadence:worker:create")
	if !ok {
		return
	}
	var req api.CreateWorkerBindingRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if err := validateWorkerBindingRequest(req); err != nil {
		httpx.WriteHTTP(w, refusal(err), requestID(r))
		return
	}
	rec := domain.WorkerBinding{
		Tenant:      tenant,
		Namespace:   namespace,
		Name:        req.Name,
		Domain:      req.Domain,
		Tasklist:    req.Tasklist,
		WorkerID:    req.WorkerID,
		ActivityMap: req.ActivityMap,
		Enabled:     true,
	}
	rec.Pollers.Activity = req.Pollers.Activity
	rec.Limits.MaxInflightTasks = req.Limits.MaxInflightTasks
	if rec.Pollers.Activity <= 0 {
		rec.Pollers.Activity = 1
	}
	if rec.Limits.MaxInflightTasks <= 0 {
		rec.Limits.MaxInflightTasks = s.cfg.CSCadencePoller.Limits.MaxInflightTasksDefault
	}
	if err := s.store.PutWorkerBinding(r.Context(), rec); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "cadence.worker.create", fmt.Sprintf("cadence://%s/%s/%s", tenant, namespace, rec.Name), map[string]any{"domain": rec.Domain, "tasklist": rec.Tasklist})
	httpx.WriteJSON(w, http.StatusCreated, rec)
}

func (s *server) deleteWorkerBinding(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:cadence:worker:delete")
	if !ok {
		return
	}
	if err := validateName("worker binding", name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.DeleteWorkerBinding(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "cadence.worker.delete", fmt.Sprintf("cadence://%s/%s/%s", tenant, namespace, name), nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func validateWorkerBindingRequest(req api.CreateWorkerBindingRequest) error {
	if err := validateName("worker binding", req.Name); err != nil {
		return err
	}
	cadenceDomain := strings.TrimSpace(req.Domain)
	if cadenceDomain == "" || len(cadenceDomain) > 128 {
		return fmt.Errorf("invalid cadence domain")
	}
	tasklist := strings.TrimSpace(req.Tasklist)
	if tasklist == "" || len(tasklist) > 128 {
		return fmt.Errorf("invalid cadence tasklist")
	}
	workerID := strings.TrimSpace(req.WorkerID)
	if workerID == "" || len(workerID) > 128 {
		return fmt.Errorf("invalid cadence worker_id")
	}
	if len(req.ActivityMap) == 0 {
		return fmt.Errorf("activity_map is required")
	}
	for activityType, ref := range req.ActivityMap {
		if strings.TrimSpace(activityType) == "" {
			return fmt.Errorf("invalid activity map entry")
		}
		if strings.TrimSpace(ref.Function) == "" || len(ref.Function) > 64 {
			return fmt.Errorf("invalid function reference in activity_map")
		}
		if err := domain.ValidateAlias(ref.Alias); err != nil {
			return err
		}
		if ref.Version < 0 {
			return fmt.Errorf("invalid version reference in activity_map")
		}
	}
	if req.Pollers.Activity < 0 || req.Pollers.Activity > 256 {
		return fmt.Errorf("pollers.activity out of range")
	}
	if req.Limits.MaxInflightTasks < 0 || req.Limits.MaxInflightTasks > 100000 {
		return fmt.Errorf("limits.max_inflight_tasks out of range")
	}
	return nil
}
