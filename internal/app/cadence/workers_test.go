package cadence

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

type store struct {
	bindings map[string]domain.WorkerBinding
	err      error
	// afterRead, when set, runs once after the next read of a binding by its
	// name: what another request does between the read of a create or an
	// update and its write.
	afterRead func()
}

func (s *store) CreateWorkerBinding(_ context.Context, rec domain.WorkerBinding) error {
	if s.err != nil {
		return s.err
	}
	if _, taken := s.bindings[rec.Name]; taken {
		return domain.Exists("the name has a worker binding")
	}
	s.bindings[rec.Name] = rec
	return nil
}

func (s *store) ReplaceWorkerBinding(_ context.Context, read, next domain.WorkerBinding) error {
	if s.err != nil {
		return s.err
	}
	if stored, ok := s.bindings[read.Name]; !ok || !reflect.DeepEqual(stored, read) {
		return domain.NotFound("worker binding")
	}
	s.bindings[next.Name] = next
	return nil
}

func (s *store) GetWorkerBinding(_ context.Context, _, _, name string) (domain.WorkerBinding, error) {
	if s.err != nil {
		return domain.WorkerBinding{}, s.err
	}
	rec, ok := s.bindings[name]
	if cross := s.afterRead; cross != nil {
		s.afterRead = nil
		cross()
	}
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

// tenantDomains gives the tenant of the tests, acme, the domain of payments.
var tenantDomains = domain.CadenceDomains{"acme": {"payments"}}

// A binding names only a Cadence domain of its tenant. A create or an update
// that names another, whether another tenant owns it or none does, is 403
// CS_AUTHZ_DENIED, which says where the operator gives domains; it stores
// nothing and is not audited. So a binding stored with such a domain is not
// enabled again. Without domains, no tenant has one.
func TestAWorkerBindingNamesOnlyADomainOfItsTenant(t *testing.T) {
	given := domain.CadenceDomains{"acme": {"payments"}, "globex": {"shipping"}}
	for _, tc := range []struct {
		name    string
		domains Domains
		domain  string
		owned   bool
	}{
		{"a domain of the tenant", given, "payments", true},
		{"a domain no tenant owns", given, "orders", false},
		{"a domain of another tenant", given, "shipping", false},
		{"domains for other tenants alone", domain.CadenceDomains{"globex": {"payments"}}, "payments", false},
		{"no domains at all", nil, "payments", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := payments
			req.Domain = tc.domain
			refused := func(op string, err error) {
				t.Helper()
				var csErr *cserrors.CSError
				if !errors.As(err, &csErr) || csErr.Code != cserrors.CSAuthzDenied ||
					!strings.Contains(csErr.Message, strconv.Quote(tc.domain)) || !strings.Contains(csErr.Message, "cs_cadence_poller.tenant_domains") {
					t.Fatalf("%s of the domain %q = %v, want %s naming the domain and cs_cadence_poller.tenant_domains", op, tc.domain, err, cserrors.CSAuthzDenied)
				}
			}

			st, tr := &store{bindings: map[string]domain.WorkerBinding{}}, &trail{}
			svc := New(st, tr, Options{Domains: tc.domains})
			_, err := svc.CreateWorker(t.Context(), "acme", "default", req)
			switch _, stored := st.bindings["payments"]; {
			case tc.owned && (err != nil || !stored || len(tr.changes) != 1):
				t.Fatalf("the create of a domain of the tenant = %v; stored %v, audited %+v", err, stored, tr.changes)
			case !tc.owned:
				refused("the create", err)
				if stored || len(tr.changes) != 0 {
					t.Fatalf("the refused create stored %v, audited %+v", stored, tr.changes)
				}
			}

			// A binding of the domain stored paused, as one may be from before
			// the operator gave each tenant its domains: an update enables it
			// only in a domain of the tenant.
			before := domain.WorkerBinding{Tenant: "acme", Namespace: "default", Name: "payments", Domain: tc.domain, Tasklist: "activities", Enabled: false}
			st.bindings["payments"], tr.changes = before, nil
			on := true
			req.Enabled = &on
			rec, err := svc.UpdateWorker(t.Context(), "acme", "default", "payments", req)
			if tc.owned {
				if err != nil || !rec.Enabled || !st.bindings["payments"].Enabled || len(tr.changes) != 1 {
					t.Fatalf("the update of a domain of the tenant = %+v, %v; stored %+v", rec, err, st.bindings["payments"])
				}
				return
			}
			refused("the update", err)
			if !reflect.DeepEqual(st.bindings["payments"], before) || len(tr.changes) != 0 {
				t.Fatalf("the refused update stored %+v, audited %+v", st.bindings["payments"], tr.changes)
			}
		})
	}
}

func TestCreateWorkerAppliesTheDefaults(t *testing.T) {
	st, tr := &store{bindings: map[string]domain.WorkerBinding{}}, &trail{}
	svc := New(st, tr, Options{MaxInflightTasksDefault: 7, Domains: tenantDomains})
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
	svc := New(&store{err: down}, tr, Options{Domains: tenantDomains})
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
	svc := New(st, nil, Options{Domains: tenantDomains})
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
	known := New(st, nil, Options{CodecKnown: func(name string) bool { return name == "protobuf" || builtinCodec(name) }, Domains: tenantDomains})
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
	svc := New(st, tr, Options{MaxInflightTasksDefault: 4, Domains: tenantDomains})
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
	svc := New(st, tr, Options{Domains: tenantDomains})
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

// A create that finds the name free and, before it stores its binding, is
// crossed by another create of the name is refused like any taken name, and
// the binding that was stored stays.
func TestCreateWorkerThatLosesTheNameIsRefused(t *testing.T) {
	st, tr := &store{bindings: map[string]domain.WorkerBinding{}}, &trail{}
	svc := New(st, tr, Options{Domains: tenantDomains})
	st.afterRead = func() { st.bindings["payments"] = domain.WorkerBinding{Name: "payments", Tasklist: "elsewhere"} }
	_, err := svc.CreateWorker(t.Context(), "acme", "default", payments)
	var csErr *cserrors.CSError
	if !errors.Is(err, domain.ErrExists) || !errors.As(err, &csErr) || csErr.Code != cserrors.CSAlreadyExists {
		t.Fatalf("the create that lost the name = %v, want domain.ErrExists as CS_ALREADY_EXISTS", err)
	}
	if rec := st.bindings["payments"]; rec.Tasklist != "elsewhere" || len(tr.changes) != 0 {
		t.Fatalf("stored %+v, audited %+v", rec, tr.changes)
	}
}

// An update that finds the binding and, before it writes, is crossed by its
// delete does not write the binding back. One that another update crosses
// is stored over what that update left.
func TestUpdateWorkerIsCrossedByOtherRequests(t *testing.T) {
	req := payments
	req.Tasklist = "other"
	t.Run("a delete", func(t *testing.T) {
		st, tr := &store{bindings: map[string]domain.WorkerBinding{"payments": {Name: "payments"}}}, &trail{}
		svc := New(st, tr, Options{Domains: tenantDomains})
		st.afterRead = func() { delete(st.bindings, "payments") }
		if _, err := svc.UpdateWorker(t.Context(), "acme", "default", "payments", req); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("the update crossed by a delete = %v, want domain.ErrNotFound", err)
		}
		if rec, written := st.bindings["payments"]; written || len(tr.changes) != 0 {
			t.Fatalf("stored %+v, audited %+v", rec, tr.changes)
		}
	})
	t.Run("another update", func(t *testing.T) {
		st, tr := &store{bindings: map[string]domain.WorkerBinding{"payments": {Name: "payments"}}}, &trail{}
		svc := New(st, tr, Options{Domains: tenantDomains})
		st.afterRead = func() { st.bindings["payments"] = domain.WorkerBinding{Name: "payments", Tasklist: "elsewhere"} }
		rec, err := svc.UpdateWorker(t.Context(), "acme", "default", "payments", req)
		if err != nil || rec.Tasklist != "other" || st.bindings["payments"].Tasklist != "other" || len(tr.changes) != 1 {
			t.Fatalf("updated %+v, %v; stored %+v, audited %+v", rec, err, st.bindings["payments"], tr.changes)
		}
	})
	t.Run("a binding that keeps changing", func(t *testing.T) {
		st, tr := &store{bindings: map[string]domain.WorkerBinding{"payments": {Name: "payments"}}}, &trail{}
		svc := New(st, tr, Options{Domains: tenantDomains})
		var cross func()
		cross = func() {
			changed := st.bindings["payments"]
			changed.Pollers.Activity++
			st.bindings["payments"] = changed
			st.afterRead = cross
		}
		st.afterRead = cross
		_, err := svc.UpdateWorker(t.Context(), "acme", "default", "payments", req)
		var csErr *cserrors.CSError
		if !errors.As(err, &csErr) || csErr.Code != cserrors.CSStorageCASFailed {
			t.Fatalf("the update = %v, want %s", err, cserrors.CSStorageCASFailed)
		}
		if rec := st.bindings["payments"]; rec.Tasklist != "" || len(tr.changes) != 0 {
			t.Fatalf("stored %+v, audited %+v", rec, tr.changes)
		}
	})
}
