package cadence

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/app/paging"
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

func (s *store) GetWorkerBinding(_ context.Context, _, _, name string) (domain.WorkerBinding, error) {
	if s.err != nil {
		return domain.WorkerBinding{}, s.err
	}
	rec, ok := s.bindings[name]
	if !ok {
		return domain.WorkerBinding{}, domain.NotFound("worker binding")
	}
	return rec, nil
}

func (s *store) ListWorkerBindings(context.Context, string, string) ([]domain.WorkerBinding, error) {
	if s.err != nil {
		return nil, s.err
	}
	var out []domain.WorkerBinding
	for _, name := range slices.Sorted(maps.Keys(s.bindings)) {
		out = append(out, s.bindings[name])
	}
	return out, nil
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
	set.Name = "payments-set"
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

// The kind and the codecs of a request are kept: a binding is an activity
// binding unless it says workflow, and enabled unless it says otherwise.
func TestCreateWorkerKeepsTheKindAndTheCodecs(t *testing.T) {
	st := &store{bindings: map[string]domain.WorkerBinding{}}
	svc := New(st, nil, Options{})
	rec, err := svc.CreateWorker(t.Context(), "acme", "default", payments)
	if err != nil || rec.Kind != domain.CadenceBindingKindActivity || rec.InputCodec != "" || !rec.Enabled {
		t.Fatalf("a binding that names no kind = %+v, %v", rec, err)
	}
	off := false
	req := payments
	req.Kind, req.InputCodec, req.OutputCodec, req.Enabled = "workflow", "msgpack", "raw", &off
	if rec, err = svc.UpdateWorker(t.Context(), "acme", "default", "payments", req); err != nil {
		t.Fatal(err)
	}
	stored := st.bindings["payments"]
	if stored.Kind != "workflow" || stored.InputCodec != "msgpack" || stored.OutputCodec != "raw" || stored.Enabled || rec.Kind != "workflow" {
		t.Fatalf("stored %+v", stored)
	}
	var csErr *cserrors.CSError
	req.Kind = "child"
	if _, err := svc.CreateWorker(t.Context(), "acme", "default", req); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed {
		t.Fatalf("a kind that does not exist = %v", err)
	}
	req.Kind, req.OutputCodec = "", "protobuf"
	if _, err := svc.CreateWorker(t.Context(), "acme", "default", req); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationUnsupportedCodec {
		t.Fatalf("a codec the poller does not have = %v", err)
	}
	// The poller may have more codecs than the built-in ones.
	known := New(st, nil, Options{CodecKnown: func(name string) bool { return name == "protobuf" || builtinCodec(name) }})
	if _, err := known.UpdateWorker(t.Context(), "acme", "default", "payments", req); err != nil {
		t.Fatalf("a codec the poller has = %v", err)
	}
}

func TestGetAndListWorkers(t *testing.T) {
	st := &store{bindings: map[string]domain.WorkerBinding{"b-two": {Name: "b-two"}, "a-one": {Name: "a-one"}}}
	svc := New(st, nil, Options{})
	if rec, err := svc.GetWorker(t.Context(), "acme", "default", "a-one"); err != nil || rec.Name != "a-one" {
		t.Fatalf("GetWorker = %+v, %v", rec, err)
	}
	if _, err := svc.GetWorker(t.Context(), "acme", "default", "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("a binding that does not exist = %v", err)
	}
	var csErr *cserrors.CSError
	if _, err := svc.GetWorker(t.Context(), "acme", "default", "Bad Name"); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationName {
		t.Fatalf("a name no binding can have = %v", err)
	}
	all, _ := paging.Parse("", "")
	list, next, err := svc.ListWorkers(t.Context(), "acme", "default", all)
	if err != nil || len(list) != 2 || list[0].Name != "a-one" || list[1].Name != "b-two" || next != "" {
		t.Fatalf("ListWorkers = %+v, %q, %v", list, next, err)
	}
	one, _ := paging.Parse("1", "")
	first, next, err := svc.ListWorkers(t.Context(), "acme", "default", one)
	if err != nil || len(first) != 1 || first[0].Name != "a-one" || next == "" {
		t.Fatalf("the first page of one = %+v, %q, %v", first, next, err)
	}
	after, _ := paging.Parse("1", next)
	second, next, err := svc.ListWorkers(t.Context(), "acme", "default", after)
	if err != nil || len(second) != 1 || second[0].Name != "b-two" || next != "" {
		t.Fatalf("the second page of one = %+v, %q, %v", second, next, err)
	}
	empty, _, err := New(&store{bindings: map[string]domain.WorkerBinding{}}, nil, Options{}).ListWorkers(t.Context(), "acme", "default", all)
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("no bindings = %#v, %v; want an empty list", empty, err)
	}
}

// An update replaces the settings of a binding that exists, under the name
// of the path, and is audited as such.
func TestUpdateWorker(t *testing.T) {
	st, tr := &store{bindings: map[string]domain.WorkerBinding{}}, &trail{}
	svc := New(st, tr, Options{MaxInflightTasksDefault: 4})
	if _, err := svc.UpdateWorker(t.Context(), "acme", "default", "payments", payments); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("updating a binding that does not exist = %v", err)
	}
	if _, err := svc.CreateWorker(t.Context(), "acme", "default", payments); err != nil {
		t.Fatal(err)
	}
	req := payments
	req.Name, req.Tasklist = "ignored", "other"
	rec, err := svc.UpdateWorker(t.Context(), "acme", "default", "payments", req)
	if err != nil || rec.Name != "payments" || rec.Tasklist != "other" || st.bindings["payments"].Tasklist != "other" {
		t.Fatalf("UpdateWorker = %+v, %v", rec, err)
	}
	if _, ok := st.bindings["ignored"]; ok {
		t.Fatal("the update created a binding under the name of its body")
	}
	if last := tr.changes[len(tr.changes)-1]; last.Action != "cadence.worker.update" || last.Resource != "cadence://acme/default/payments" {
		t.Fatalf("audited %+v", last)
	}
}

// A binding is created once: a create under a taken name is 409
// CS_ALREADY_EXISTS and changes nothing. Changing it is UpdateWorker's job.
func TestCreateWorkerRefusesANameThatIsTaken(t *testing.T) {
	st, tr := &store{bindings: map[string]domain.WorkerBinding{}}, &trail{}
	svc := New(st, tr, Options{})
	if _, err := svc.CreateWorker(t.Context(), "acme", "default", payments); err != nil {
		t.Fatal(err)
	}
	other := payments
	other.Tasklist = "elsewhere"
	_, err := svc.CreateWorker(t.Context(), "acme", "default", other)
	var csErr *cserrors.CSError
	if !errors.Is(err, domain.ErrExists) || !errors.As(err, &csErr) || csErr.Code != cserrors.CSAlreadyExists {
		t.Fatalf("a second create of the name: %v", err)
	}
	if rec := st.bindings["payments"]; rec.Tasklist != "activities" || len(tr.changes) != 1 {
		t.Fatalf("the refused create changed %+v, audited %d", rec, len(tr.changes))
	}
}
