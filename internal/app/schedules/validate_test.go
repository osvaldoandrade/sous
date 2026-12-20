package schedules

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Moved from TestValidationHelpersForPublishScheduleWorker in
// internal/roles/control, with the validation it tests.
func TestValidateNormalizesAndChecksSchedules(t *testing.T) {
	req := Request{
		Name:         " schedule_ok ",
		EverySeconds: 30,
		Ref:          domain.Ref{Function: "fn1", Alias: "prod"},
	}
	if err := Validate(&req); err != nil {
		t.Fatalf("Validate valid failed: %v", err)
	}
	if req.OverlapPolicy != "skip" {
		t.Fatalf("Validate should default overlap policy to skip, got %q", req.OverlapPolicy)
	}
	if req.Name != "schedule_ok" {
		t.Fatalf("Validate should trim name, got %q", req.Name)
	}
	badReq := Request{Name: "ab", EverySeconds: 1, Ref: domain.Ref{Function: "fn1"}}
	if err := Validate(&badReq); err == nil {
		t.Fatal("Validate should reject short names")
	}
	badReq = Request{Name: "sched", EverySeconds: 86401, Ref: domain.Ref{Function: "fn1"}}
	if err := Validate(&badReq); err == nil {
		t.Fatal("Validate should reject every_seconds > 86400")
	}
	badReq = Request{Name: "sched", EverySeconds: 1, OverlapPolicy: "bad", Ref: domain.Ref{Function: "fn1"}}
	if err := Validate(&badReq); err == nil {
		t.Fatal("Validate should reject invalid overlap policy")
	}
	badReq = Request{Name: "sched", EverySeconds: 1, Ref: domain.Ref{Function: "", Alias: "prod"}}
	if err := Validate(&badReq); err == nil {
		t.Fatal("Validate should reject missing function")
	}
	badReq = Request{Name: "sched", EverySeconds: 1, Ref: domain.Ref{Function: "fn1", Alias: "_"}}
	if err := Validate(&badReq); err == nil {
		t.Fatal("Validate should reject invalid alias")
	}
	badReq = Request{Name: "sched", EverySeconds: 1, Ref: domain.Ref{Function: "fn1", Version: -1}}
	if err := Validate(&badReq); err == nil {
		t.Fatal("Validate should reject negative version")
	}

	// E4.01: cron-kind validation. A valid cron expression with a known
	// timezone should pass; mixing cron with every_seconds or supplying
	// garbage must fail with a clear validation error.
	cronReq := Request{
		Name: "cron_ok",
		Kind: "cron",
		Cron: "*/15 * * * *",
		TZ:   "America/Sao_Paulo",
		Ref:  domain.Ref{Function: "fn1", Alias: "prod"},
	}
	if err := Validate(&cronReq); err != nil {
		t.Fatalf("Validate cron valid failed: %v", err)
	}
	mixed := Request{
		Name:         "mixed",
		Cron:         "*/15 * * * *",
		EverySeconds: 30,
		Ref:          domain.Ref{Function: "fn1"},
	}
	if err := Validate(&mixed); err == nil {
		t.Fatal("Validate should reject cron + every_seconds")
	}
	badCron := Request{
		Name: "badcron",
		Kind: "cron",
		Cron: "not a cron",
		Ref:  domain.Ref{Function: "fn1"},
	}
	if err := Validate(&badCron); err == nil {
		t.Fatal("Validate should reject malformed cron")
	}
	badTZ := Request{
		Name: "badtz",
		Kind: "cron",
		Cron: "*/15 * * * *",
		TZ:   "Mars/Olympus_Mons",
		Ref:  domain.Ref{Function: "fn1"},
	}
	if err := Validate(&badTZ); err == nil {
		t.Fatal("Validate should reject unknown timezone")
	}
	badKind := Request{
		Name: "badkind",
		Kind: "wat",
		Cron: "*/15 * * * *",
		Ref:  domain.Ref{Function: "fn1"},
	}
	if err := Validate(&badKind); err == nil {
		t.Fatal("Validate should reject unknown kind")
	}
	badJitter := Request{
		Name:     "badjit",
		Kind:     "cron",
		Cron:     "*/15 * * * *",
		JitterMs: 4_000_000,
		Ref:      domain.Ref{Function: "fn1"},
	}
	if err := Validate(&badJitter); err == nil {
		t.Fatal("Validate should reject excessive jitter_ms")
	}
}
