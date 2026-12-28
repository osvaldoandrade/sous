package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// The lists of the storage, which the suite of runSuite runs on both stores:
// every one walks its records page by page, each once, in its order.

// walk reads every page of a list, limit records at a time, and returns the
// records and the number of pages. No page holds more than limit.
func walk[T any](t *testing.T, limit int, list func(after string, limit int) ([]T, string, error)) ([]T, int) {
	t.Helper()
	var all []T
	after := ""
	for pages := 1; ; pages++ {
		page, next, err := list(after, limit)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		if len(page) > limit {
			t.Fatalf("page %d holds %d records, more than %d", pages, len(page), limit)
		}
		all = append(all, page...)
		if next == "" {
			return all, pages
		}
		if pages > 100 {
			t.Fatal("the pages never end")
		}
		after = next
	}
}

// wantBadCursor returns the check of a page asked from a position that the
// list did not give: it fails with CS_VALIDATION_FAILED.
func wantBadCursor(t *testing.T) func(any, string, error) {
	return func(_ any, _ string, err error) {
		t.Helper()
		if codeOf(err) != cserrors.CSValidationFailed {
			t.Fatalf("a position the list did not give: err = %v, want %s", err, cserrors.CSValidationFailed)
		}
	}
}

func names[T any](records []T, name func(T) string) string {
	out := make([]string, len(records))
	for i, r := range records {
		out[i] = name(r)
	}
	return strings.Join(out, " ")
}

func functionName(f domain.Function) string { return f.Name }

func testListFunctions(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	create := func(s *Store, tenant, namespace, name string) {
		t.Helper()
		check(t, s.CreateFunction(ctx, domain.Function{Tenant: tenant, Namespace: namespace, Name: name, Runtime: "cs-js"}))
	}
	for _, name := range []string{"f04", "f00", "f06", "f02", "f01", "f05", "f03"} {
		create(a, tenant, "default", name)
	}
	create(a, tenant, "defaults", "g00")
	create(a, tenant, "zeta", "z00")
	create(a, tenant, "zeta", "z01")
	create(a, newTenant(), "default", "stranger")
	list := func(s *Store, namespace string) func(string, int) ([]domain.Function, string, error) {
		return func(after string, limit int) ([]domain.Function, string, error) {
			return s.ListFunctions(ctx, tenant, namespace, after, limit)
		}
	}
	all, pages := walk(t, 3, list(b, "default"))
	if got := names(all, functionName); got != "f00 f01 f02 f03 f04 f05 f06" || pages != 3 {
		t.Fatalf("the functions of default = %q in %d pages", got, pages)
	}
	if all[0].Tenant != tenant || all[0].Namespace != "default" || all[0].Runtime != "cs-js" {
		t.Fatalf("a listed function = %+v", all[0])
	}

	// A function whose delete started is not listed; one created again is.
	check(t, b.SoftDeleteFunction(ctx, tenant, "default", "f03", 1))
	if got, _ := walk(t, 3, list(a, "default")); names(got, functionName) != "f00 f01 f02 f04 f05 f06" {
		t.Fatalf("after a delete started: %q", names(got, functionName))
	}
	check(t, a.PurgeFunction(ctx, tenant, "default", "f03"))
	create(b, tenant, "default", "f03")
	if got, _ := walk(t, 10, list(a, "default")); names(got, functionName) != "f00 f01 f02 f03 f04 f05 f06" {
		t.Fatalf("after it was created again: %q", names(got, functionName))
	}

	// A create that stopped after the record is completed by repeating it.
	half := domain.Function{Tenant: tenant, Namespace: "zeta", Name: "z02"}
	doc, _ := json.Marshal(half)
	check(t, wantTrue(a.db.put(ctx, row{key: functionPartition(tenant, "zeta", "z02").row(functionRow), doc: doc}, a.db.absent())))
	if got, _ := walk(t, 10, list(b, "zeta")); names(got, functionName) != "z00 z01" {
		t.Fatalf("a half-created function is listed: %q", names(got, functionName))
	}
	if err := b.CreateFunction(ctx, half); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("creating it again: %v", err)
	}
	if got, _ := walk(t, 10, list(b, "zeta")); names(got, functionName) != "z00 z01 z02" {
		t.Fatalf("after the create was repeated: %q", names(got, functionName))
	}

	// The position of one namespace is no position in another.
	_, zeta, err := a.ListFunctions(ctx, tenant, "zeta", "", 1)
	if err != nil || zeta == "" {
		t.Fatalf("a page of zeta: %q, %v", zeta, err)
	}
	wantBadCursor(t)(a.ListFunctions(ctx, tenant, "default", zeta, 1))
	if got, _ := walk(t, 10, list(a, "nothing")); len(got) != 0 {
		t.Fatalf("an empty namespace lists %+v", got)
	}
}

func testListNamespaces(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	create := func(tenant, namespace, name string) {
		t.Helper()
		check(t, a.CreateFunction(ctx, domain.Function{Tenant: tenant, Namespace: namespace, Name: name}))
	}
	create(tenant, "delta", "d1")
	create(tenant, "delta", "d2")
	for i := range 5 {
		create(tenant, "beta", fmt.Sprint("b", i))
	}
	create(tenant, "alpha", "a1")
	create(tenant, "gamma", "g1")
	check(t, a.SoftDeleteFunction(ctx, tenant, "gamma", "g1", 1))
	create(newTenant(), "omega", "o1")
	for _, limit := range []int{1, 2, 10} {
		all, pages := walk(t, limit, func(after string, limit int) ([]string, string, error) {
			return b.ListNamespaces(ctx, tenant, after, limit)
		})
		if strings.Join(all, " ") != "alpha beta delta" || pages != (3+limit-1)/limit {
			t.Fatalf("namespaces %d at a time = %v in %d pages", limit, all, pages)
		}
	}
}

func testListVersions(t *testing.T, a, b *Store) {
	ctx, tenant, stranger := context.Background(), newTenant(), newTenant()
	check(t, a.CreateFunction(ctx, pay(tenant)))
	check(t, a.CreateFunction(ctx, pay(stranger)))
	for i := range 5 {
		draft := fmt.Sprint("d", i)
		n := must(a.ReserveVersion(ctx, tenant, "default", "pay", draft))
		check(t, a.PublishVersion(ctx, publication(tenant, draft, n, []byte(draft), "")))
	}
	other := publication(stranger, "x", 1, []byte("x"), "")
	check(t, a.PublishVersion(ctx, other))
	all, pages := walk(t, 2, func(after string, limit int) ([]domain.Version, string, error) {
		return b.ListVersions(ctx, tenant, "default", "pay", after, limit)
	})
	numbers := names(all, func(v domain.Version) string { return fmt.Sprint(v.Version) })
	if numbers != "1 2 3 4 5" || pages != 3 || all[4].SHA256 != digest([]byte("d4")) || all[0].Config.TimeoutMS != 1000 {
		t.Fatalf("versions %q in %d pages: %+v", numbers, pages, all)
	}
	wantBadCursor(t)(b.ListVersions(ctx, tenant, "default", "pay", "alias/prod", 2))
	if got, next, err := b.ListVersions(ctx, tenant, "default", "ship", "", 2); len(got) != 0 || next != "" || err != nil {
		t.Fatalf("a function without versions lists %+v, %q, %v", got, next, err)
	}
}

func testDeleteAlias(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	check(t, a.CreateFunction(ctx, pay(tenant)))
	check(t, a.SetAlias(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), "prod", 1))
	check(t, a.SetAlias(ctx, tenant, "default", "pay", pay(tenant).Incarnation(), "canary", 2))
	check(t, b.DeleteAlias(ctx, tenant, "default", "pay", "prod"))
	_, err := a.GetAlias(ctx, tenant, "default", "pay", "prod")
	wantNotFound(t, err)
	if left := must(a.ListAliases(ctx, tenant, "default", "pay")); len(left) != 1 || left[0].Alias != "canary" {
		t.Fatalf("aliases after the delete = %+v", left)
	}
	wantNotFound(t, b.DeleteAlias(ctx, tenant, "default", "pay", "prod"))
	wantNotFound(t, b.DeleteAlias(ctx, newTenant(), "default", "pay", "canary"))
}

func testListSchedules(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	put := func(tenant, namespace, name string) {
		t.Helper()
		check(t, a.PutSchedule(ctx, domain.Schedule{Tenant: tenant, Namespace: namespace, Name: name, EverySeconds: 60, Ref: domain.Ref{Function: "pay"}}))
	}
	for _, name := range []string{"s3", "s1", "s5", "s2", "s4"} {
		put(tenant, "default", name)
	}
	put(tenant, "defaults", "t1")
	put(newTenant(), "default", "stranger")
	all, pages := walk(t, 2, func(after string, limit int) ([]domain.Schedule, string, error) {
		return b.ListSchedules(ctx, tenant, "default", after, limit)
	})
	if got := names(all, func(s domain.Schedule) string { return s.Name }); got != "s1 s2 s3 s4 s5" || pages != 3 || all[0].EverySeconds != 60 {
		t.Fatalf("schedules %q in %d pages", got, pages)
	}
	_, next, err := b.ListSchedules(ctx, tenant, "default", "", 1)
	if err != nil || next == "" {
		t.Fatalf("a page of default: %q, %v", next, err)
	}
	wantBadCursor(t)(b.ListSchedules(ctx, tenant, "defaults", next, 1))
	wantBadCursor(t)(b.ListSchedules(ctx, newTenant(), "default", next, 1))
}

// activation is a finished activation of tenant that started at startMS.
func activation(tenant, id, namespace, function, status string, startMS int64) domain.Activation {
	return domain.Activation{
		ActivationID: id, Tenant: tenant, Namespace: namespace, Function: function, Status: status,
		StartMS: startMS, EndMS: startMS + 5, DurationMS: 5, Trigger: domain.Trigger{Type: "api", Source: map[string]any{"mode": "sync"}},
	}
}

func testListActivations(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	record := func(rec domain.Activation, ttl time.Duration) {
		t.Helper()
		rec.Result = &domain.FunctionResponse{StatusCode: 200, Body: "result"}
		check(t, a.RecordActivation(ctx, rec, []string{"line"}, ttl))
	}
	record(activation(tenant, "a1", "default", "pay", "success", 1000), time.Hour)
	record(activation(tenant, "a3", "default", "ship", "success", 3000), time.Hour)
	record(activation(tenant, "a4", "other", "pay", "success", 4000), time.Hour)
	record(activation(tenant, "a5", "default", "pay", "success", 5000), time.Minute)
	record(activation(newTenant(), "a9", "default", "pay", "success", 2500), time.Hour)
	// Queued work is listed once it finished, with its final state.
	queued := activation(tenant, "a2", "default", "pay", "running", 2000)
	check(t, wantTrue(b.StartActivation(ctx, queued, time.Hour)))
	queued.Status, queued.Error = "error", &domain.InvocationError{Type: "Error", Message: strings.Repeat("m", 2*maxListedErrorBytes), Stack: "at f"}
	check(t, wantTrue(b.CompleteActivation(ctx, queued, time.Hour)))
	check(t, b.SaveActivationLogs(ctx, queued, nil, time.Hour))
	check(t, wantTrue(b.StartActivation(ctx, activation(tenant, "a6", "default", "pay", "running", 6000), time.Hour)))

	ids := func(s *Store, filter domain.ActivationFilter, limit int) (string, int) {
		t.Helper()
		all, pages := walk(t, limit, func(after string, limit int) ([]domain.Activation, string, error) {
			return s.ListActivations(ctx, tenant, filter, after, limit)
		})
		return names(all, func(a domain.Activation) string { return a.ActivationID }), pages
	}
	if got, pages := ids(b, domain.ActivationFilter{}, 2); got != "a5 a4 a3 a2 a1" || pages != 3 {
		t.Fatalf("the activations of the tenant = %q in %d pages", got, pages)
	}
	if got, _ := ids(later(b, 2*time.Minute), domain.ActivationFilter{}, 2); got != "a4 a3 a2 a1" {
		t.Fatalf("after one expired: %q", got)
	}
	for _, c := range []struct {
		filter domain.ActivationFilter
		want   string
	}{
		{domain.ActivationFilter{Namespace: "default", Function: "pay"}, "a5 a2 a1"},
		{domain.ActivationFilter{Function: "pay"}, "a5 a4 a2 a1"},
		{domain.ActivationFilter{Namespace: "default"}, "a5 a3 a2 a1"},
		{domain.ActivationFilter{Status: "error"}, "a2"},
		{domain.ActivationFilter{SinceMS: 2000, UntilMS: 5000}, "a4 a3 a2"},
		{domain.ActivationFilter{Namespace: "default", Function: "pay", SinceMS: 1001}, "a5 a2"},
		{domain.ActivationFilter{SinceMS: 5000, UntilMS: 2000}, ""},
	} {
		if got, _ := ids(a, c.filter, 1); got != c.want {
			t.Errorf("activations of %+v = %q, want %q", c.filter, got, c.want)
		}
	}
	// A page looks at no more than Scan activations and says where to go on.
	if got, pages := ids(a, domain.ActivationFilter{Status: "error", Scan: 2}, 1); got != "a2" || pages < 2 {
		t.Fatalf("the failed activations, 2 looked at a time = %q in %d pages", got, pages)
	}

	listed, _, err := a.ListActivations(ctx, tenant, domain.ActivationFilter{Status: "error", Scan: 100}, "", 1)
	if err != nil || len(listed) != 1 {
		t.Fatalf("the failed activation: %+v, %v", listed, err)
	}
	if got := listed[0]; got.Result != nil || got.Error.Stack != "" || len(got.Error.Message) != maxListedErrorBytes || got.Trigger.Type != "api" || got.EndMS != 2005 {
		t.Fatalf("a listed activation keeps %+v", got)
	}
	if full := must(a.GetActivation(ctx, tenant, "a2")); full.Error.Stack != "at f" {
		t.Fatalf("the record lost its stack: %+v", full.Error)
	}
	wantBadCursor(t)(a.ListActivations(ctx, tenant, domain.ActivationFilter{}, "nonsense", 1))
	wantBadCursor(t)(a.ListActivations(ctx, tenant, domain.ActivationFilter{}, "default/pay", 1))
}

func testAudit(t *testing.T, a, b *Store) {
	ctx, tenant, now := context.Background(), newTenant(), time.Now()
	// The newest three expire first, and must not use up the limit.
	for i := 0; i < 10; i++ {
		ttl := time.Hour
		if i >= 7 {
			ttl = time.Minute
		}
		e := domain.AuditEvent{EventID: fmt.Sprint("e", i), Timestamp: now.Add(time.Duration(i) * time.Second), Tenant: tenant, Actor: fmt.Sprint("u", i%2), Action: "a"}
		raw, err := json.Marshal(e)
		check(t, err)
		check(t, a.AppendAuditEvent(ctx, tenant, e.EventID, e.Timestamp, raw, ttl))
	}
	check(t, a.AppendAuditEvent(ctx, newTenant(), "x", now, []byte(`{"event_id":"x"}`), time.Hour))
	ids := func(s *Store, filter domain.AuditFilter, limit int) (string, int) {
		t.Helper()
		all, pages := walk(t, limit, func(after string, limit int) ([]domain.AuditEvent, string, error) {
			return s.ListAuditEvents(ctx, tenant, filter, after, limit)
		})
		return names(all, func(e domain.AuditEvent) string { return e.EventID }), pages
	}
	if got, pages := ids(b, domain.AuditFilter{}, 4); got != "e9 e8 e7 e6 e5 e4 e3 e2 e1 e0" || pages != 3 {
		t.Fatalf("the history = %q in %d pages", got, pages)
	}
	if got, _ := ids(later(b, 2*time.Minute), domain.AuditFilter{}, 4); got != "e6 e5 e4 e3 e2 e1 e0" {
		t.Fatalf("the history after some expired = %q", got)
	}
	if got, _ := ids(b, domain.AuditFilter{Actor: "u1"}, 2); got != "e9 e7 e5 e3 e1" {
		t.Fatalf("the events of u1 = %q", got)
	}
	since := now.Add(5 * time.Second).UnixMilli()
	if got, _ := ids(b, domain.AuditFilter{SinceMS: since}, 3); got != "e9 e8 e7 e6 e5" {
		t.Fatalf("the events since the fifth = %q", got)
	}
	if got, pages := ids(b, domain.AuditFilter{Actor: "u0", Scan: 3}, 1); got != "e8 e6 e4 e2 e0" || pages < 5 {
		t.Fatalf("the events of u0, 3 looked at a time = %q in %d pages", got, pages)
	}
	wantBadCursor(t)(b.ListAuditEvents(ctx, tenant, domain.AuditFilter{}, "e5", 4))
}
