package control

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

func (s *server) createSchedule(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:schedule:create")
	if !ok {
		return
	}
	var req api.CreateScheduleRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if err := validateScheduleRequest(&req); err != nil {
		httpx.WriteHTTP(w, refusal(err), requestID(r))
		return
	}
	rec := domain.Schedule{
		Tenant:        tenant,
		Namespace:     namespace,
		Name:          req.Name,
		EverySeconds:  req.EverySeconds,
		OverlapPolicy: req.OverlapPolicy,
		Ref:           req.Ref,
		Payload:       req.Payload,
		Enabled:       true,
		CreatedAtMS:   time.Now().UnixMilli(),
		Kind:          req.Kind,
		Cron:          req.Cron,
		TZ:            req.TZ,
		JitterMs:      req.JitterMs,
	}
	// The queue produces the ticks. It is asked first: it is the judge of
	// the rule, and a schedule it produces ticks for without a record here
	// removes itself at its first tick.
	if err := s.broker.PutSchedule(r.Context(), cronpkg.ForQueue(rec)); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.PutSchedule(r.Context(), rec); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "schedule.create", fmt.Sprintf("schedule://%s/%s/%s", tenant, namespace, rec.Name), map[string]any{"every_seconds": rec.EverySeconds, "overlap_policy": rec.OverlapPolicy})
	httpx.WriteJSON(w, http.StatusCreated, rec)
}

func (s *server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:schedule:delete")
	if !ok {
		return
	}
	if err := validateName("schedule", name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.DeleteSchedule(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.unschedule(r.Context(), tenant, namespace, name)
	s.auditAfterCommit(r, principal, "schedule.delete", fmt.Sprintf("schedule://%s/%s/%s", tenant, namespace, name), nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func validateScheduleRequest(req *api.CreateScheduleRequest) error {
	req.Name = strings.TrimSpace(req.Name)
	if err := validateName("schedule", req.Name); err != nil {
		return err
	}
	// E4.01: schedules are either interval (every_seconds) or cron, never
	// both. Default Kind from whichever field the caller supplied so the
	// CLI does not need to set kind explicitly.
	req.Kind = strings.TrimSpace(req.Kind)
	req.Cron = strings.TrimSpace(req.Cron)
	req.TZ = strings.TrimSpace(req.TZ)
	if req.Kind == "" {
		if req.Cron != "" {
			req.Kind = "cron"
		} else {
			req.Kind = "interval"
		}
	}
	// Mutual-exclusion check is the same regardless of which side of the
	// pair the user populated, so fail-fast before the kind-specific
	// validation below.
	if req.Cron != "" && req.EverySeconds != 0 {
		return fmt.Errorf("cron and every_seconds are mutually exclusive")
	}
	switch req.Kind {
	case "interval":
		if req.EverySeconds < 1 || req.EverySeconds > 86400 {
			return fmt.Errorf("every_seconds out of range")
		}
	case "cron":
		if req.Cron == "" {
			return fmt.Errorf("cron expression required when kind=cron")
		}
		if err := cronpkg.ValidateCron(req.Cron); err != nil {
			return fmt.Errorf("invalid cron expression: %v", err)
		}
		if _, err := cronpkg.LoadLocation(req.TZ); err != nil {
			return fmt.Errorf("invalid timezone: %v", err)
		}
	default:
		return fmt.Errorf("invalid schedule kind: %q", req.Kind)
	}
	if req.JitterMs < 0 || req.JitterMs > 3_600_000 {
		return fmt.Errorf("jitter_ms out of range")
	}
	if req.OverlapPolicy == "" {
		req.OverlapPolicy = "skip"
	}
	switch req.OverlapPolicy {
	case "skip", "queue", "parallel":
	default:
		return fmt.Errorf("invalid overlap_policy")
	}
	req.Ref.Function = strings.TrimSpace(req.Ref.Function)
	if req.Ref.Function == "" || len(req.Ref.Function) > 64 {
		return fmt.Errorf("invalid schedule function reference")
	}
	if err := domain.ValidateAlias(req.Ref.Alias); err != nil {
		return err
	}
	if req.Ref.Version < 0 {
		return fmt.Errorf("invalid schedule version reference")
	}
	return nil
}
