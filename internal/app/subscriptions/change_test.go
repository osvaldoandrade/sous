package subscriptions

import (
	"errors"
	"slices"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// firstPage is the first page of the default size.
var firstPage = paging.Request{Limit: paging.DefaultLimit}

func create(t *testing.T, svc *Service, name, topic string) domain.Subscription {
	t.Helper()
	rec, err := svc.Create(t.Context(), "acme", "default", Request{Name: name, Topic: topic, Ref: domain.Ref{Function: "fn1"}})
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestListPagesThroughTheSubscriptionsByName(t *testing.T) {
	svc, _, _ := newService(0)
	for _, name := range []string{"delta", "alpha", "echo", "charlie", "bravo"} {
		create(t, svc, name, "topic-"+name)
	}
	var walked []string
	page := paging.Request{Limit: 2}
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("the pages never end")
		}
		list, next, err := svc.List(t.Context(), "acme", "default", page)
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range list {
			walked = append(walked, rec.Name)
		}
		if next == "" {
			break
		}
		page, err = paging.Parse("2", next)
		if err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"alpha", "bravo", "charlie", "delta", "echo"}; !slices.Equal(walked, want) {
		t.Fatalf("walked %v, want %v", walked, want)
	}
}

func TestListPassesTheFailureOfTheStore(t *testing.T) {
	svc, st, _ := newService(0)
	st.err = cserrors.New(cserrors.CSStorageReadFailed, "down")
	if _, _, err := svc.List(t.Context(), "acme", "default", firstPage); code(err) != cserrors.CSStorageReadFailed {
		t.Fatalf("List = %v", err)
	}
}

func TestUpdateReplacesWhatTheSubscriptionConsumesAndRuns(t *testing.T) {
	svc, st, tr := newService(8)
	before := create(t, svc, "orders", "orders")
	before.Enabled = false
	st.byName["orders"] = before

	rec, err := svc.Update(t.Context(), "acme", "default", "orders", Request{
		Name: "ignored", Topic: " invoices ", Filter: `kind == "x"`, Ref: domain.Ref{Function: "fn2", Alias: "prod"}, Mode: "unordered",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := domain.Subscription{
		Tenant: "acme", Namespace: "default", Name: "orders", Topic: "invoices", Filter: `kind == "x"`,
		Ref: domain.Ref{Function: "fn2", Alias: "prod"}, Mode: "unordered", MaxConcurrency: 8, CreatedAtMS: before.CreatedAtMS, Enabled: false,
	}
	if rec != want || st.byName["orders"] != want {
		t.Fatalf("updated %+v, stored %+v; want %+v", rec, st.byName["orders"], want)
	}
	last := tr.changes[len(tr.changes)-1]
	if last.Action != "subscription.update" || last.Resource != "subscription://acme/default/orders" ||
		last.Detail["topic"] != "invoices" || last.Detail["previous_topic"] != "orders" || last.Detail["function"] != "fn2" {
		t.Fatalf("audited %+v", last)
	}
}

func TestUpdateRefusesWhatCreateRefuses(t *testing.T) {
	svc, st, tr := newService(0)
	create(t, svc, "orders", "orders")
	create(t, svc, "refunds", "refunds")
	for name, tc := range map[string]struct {
		target string
		req    Request
		is     func(error) bool
	}{
		"missing":  {"absent", Request{Topic: "x", Ref: domain.Ref{Function: "fn1"}}, func(err error) bool { return errors.Is(err, domain.ErrNotFound) }},
		"name":     {"ab", Request{Topic: "x", Ref: domain.Ref{Function: "fn1"}}, func(err error) bool { return code(err) == cserrors.CSValidationName }},
		"function": {"orders", Request{Topic: "x"}, func(err error) bool { return code(err) == cserrors.CSValidationFailed }},
		"reserved": {"orders", Request{Topic: "cs.invoke", Ref: domain.Ref{Function: "fn1"}}, func(err error) bool { return code(err) == cserrors.CSValidationFailed }},
		"taken":    {"orders", Request{Topic: "refunds", Ref: domain.Ref{Function: "fn1"}}, func(err error) bool { return errors.Is(err, domain.ErrExists) }},
	} {
		if _, err := svc.Update(t.Context(), "acme", "default", tc.target, tc.req); !tc.is(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if st.byName["orders"].Topic != "orders" || len(tr.changes) != 2 {
		t.Fatalf("a refused update changed %+v, audited %+v", st.byName["orders"], tr.changes)
	}
}

func TestSetEnabledDisablesAndEnablesOnceEach(t *testing.T) {
	svc, st, tr := newService(0)
	create(t, svc, "orders", "orders")
	for _, step := range []struct {
		enabled bool
		audited string
	}{
		{false, "subscription.disable"},
		{false, ""},
		{true, "subscription.enable"},
		{true, ""},
	} {
		changes := len(tr.changes)
		rec, err := svc.SetEnabled(t.Context(), "acme", "default", "orders", step.enabled)
		if err != nil || rec.Enabled != step.enabled || st.byName["orders"].Enabled != step.enabled {
			t.Fatalf("SetEnabled(%v) = %+v, %v; stored %+v", step.enabled, rec, err, st.byName["orders"])
		}
		switch {
		case step.audited == "" && len(tr.changes) != changes:
			t.Fatalf("SetEnabled(%v) of a subscription in that state audited %+v", step.enabled, tr.changes[changes:])
		case step.audited != "" && (len(tr.changes) != changes+1 || tr.changes[changes].Action != step.audited ||
			tr.changes[changes].Resource != "subscription://acme/default/orders"):
			t.Fatalf("SetEnabled(%v) audited %+v, want %s", step.enabled, tr.changes[changes:], step.audited)
		}
	}
}

func TestSetEnabledRefusesAMissingOrUnnamedSubscription(t *testing.T) {
	svc, _, tr := newService(0)
	if _, err := svc.SetEnabled(t.Context(), "acme", "default", "absent", true); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("a missing subscription = %v", err)
	}
	if _, err := svc.SetEnabled(t.Context(), "acme", "default", "", false); code(err) != cserrors.CSValidationName {
		t.Fatalf("no name = %v", err)
	}
	if len(tr.changes) != 0 {
		t.Fatalf("audited %+v", tr.changes)
	}
}

// Enabling a subscription claims its topic again, which another
// subscription may hold by then.
func TestSetEnabledPassesTheRefusalOfTheTopic(t *testing.T) {
	svc, st, _ := newService(0)
	create(t, svc, "orders", "orders")
	if _, err := svc.SetEnabled(t.Context(), "acme", "default", "orders", false); err != nil {
		t.Fatal(err)
	}
	st.err = domain.Exists("the topic has a subscription")
	if _, err := svc.SetEnabled(t.Context(), "acme", "default", "orders", true); !errors.Is(err, domain.ErrExists) {
		t.Fatalf("enabling where the topic is taken = %v", err)
	}
}
