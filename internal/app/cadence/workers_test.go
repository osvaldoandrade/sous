package cadence

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

type store struct {
	bindings map[string]domain.WorkerBinding
	err      error
}

func (s *store) PutWorkerBinding(_ context.Context, rec domain.WorkerBinding) error {
	if s.err != nil {
		return s.err
	}
	s.bindings[rec.Name] = rec
	return nil
}

func (s *store) DeleteWorkerBinding(_ context.Context, _, _, name string) error {
	if _, ok := s.bindings[name]; !ok {
		return domain.NotFound("worker binding")
	}
	delete(s.bindings, name)
	return nil
}

type trail struct{ changes []audit.Change }

func (t *trail) Committed(_ context.Context, c audit.Change) { t.changes = append(t.changes, c) }

var payments = WorkerRequest{
	Name: " payments ", Domain: "payments", Tasklist: "activities", WorkerID: "w1",
	ActivityMap: map[string]domain.Ref{"Charge": {Function: "charge", Alias: "prod"}},
}

func TestCreateWorkerAppliesTheDefaults(t *testing.T) {
	st, tr := &store{bindings: map[string]domain.WorkerBinding{}}, &trail{}
	svc := New(st, tr, Options{MaxInflightTasksDefault: 7})
	rec, err := svc.CreateWorker(t.Context(), "acme", "default", payments)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Name != "payments" || rec.Pollers.Activity != 1 || rec.Limits.MaxInflightTasks != 7 || !rec.Enabled || rec.Tenant != "acme" {
		t.Fatalf("created %+v", rec)
	}
	if _, ok := st.bindings["payments"]; !ok {
		t.Fatal("not stored")
	}
	if len(tr.changes) != 1 || tr.changes[0].Resource != "cadence://acme/default/payments" || tr.changes[0].Detail["tasklist"] != "activities" {
		t.Fatalf("audited %+v", tr.changes)
	}
	set := payments
	set.ActivityPollers, set.MaxInflightTasks = 3, 9
	if rec, _ := svc.CreateWorker(t.Context(), "acme", "default", set); rec.Pollers.Activity != 3 || rec.Limits.MaxInflightTasks != 9 {
		t.Fatalf("a binding that sets its pollers and limit = %+v", rec)
	}
}

func TestAWorkerThatFailsIsNotAudited(t *testing.T) {
	down := cserrors.New(cserrors.CSStorageUnavailable, "down")
	tr := &trail{}
	svc := New(&store{err: down}, tr, Options{})
	if _, err := svc.CreateWorker(t.Context(), "acme", "default", payments); !errors.Is(err, down) || len(tr.changes) != 0 {
		t.Fatalf("CreateWorker = %v, audited %+v", err, tr.changes)
	}
	bad := payments
	bad.Tasklist = " "
	var csErr *cserrors.CSError
	if _, err := svc.CreateWorker(t.Context(), "acme", "default", bad); !errors.As(err, &csErr) || csErr.Message != "invalid cadence tasklist" {
		t.Fatalf("an empty tasklist = %v", err)
	}
}

func TestDeleteWorker(t *testing.T) {
	st, tr := &store{bindings: map[string]domain.WorkerBinding{"payments": {Name: "payments"}}}, &trail{}
	svc := New(st, tr, Options{})
	if err := svc.DeleteWorker(t.Context(), "acme", "default", "payments"); err != nil {
		t.Fatal(err)
	}
	if len(tr.changes) != 1 || tr.changes[0].Action != "cadence.worker.delete" {
		t.Fatalf("audited %+v", tr.changes)
	}
	if err := svc.DeleteWorker(t.Context(), "acme", "default", "payments"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("deleting again = %v", err)
	}
	var csErr *cserrors.CSError
	if err := svc.DeleteWorker(t.Context(), "acme", "default", "Payments"); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationName {
		t.Fatalf("a name no binding has = %v", err)
	}
}
