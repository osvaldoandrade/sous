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

// changes are the changes of the subscription orders, each as a call.
func changes(svc *Service) map[string]func(*testing.T) (domain.Subscription, error) {
	return map[string]func(*testing.T) (domain.Subscription, error){
		"update": func(t *testing.T) (domain.Subscription, error) {
			return svc.Update(t.Context(), "acme", "default", "orders", Request{Topic: "invoices", Ref: domain.Ref{Function: "fn2"}})
		},
		"disable": func(t *testing.T) (domain.Subscription, error) {
			return svc.SetEnabled(t.Context(), "acme", "default", "orders", false)
		},
		"enable": func(t *testing.T) (domain.Subscription, error) {
			return svc.SetEnabled(t.Context(), "acme", "default", "orders", true)
		},
	}
}

// A change that finds the subscription and, before it writes, is crossed by
// its delete does not write the subscription back: the delete wins, and the
// change is answered not found and is not audited.
func TestAChangeDoesNotWriteBackASubscriptionDeletedMeanwhile(t *testing.T) {
	for _, name := range []string{"update", "disable", "enable"} {
		t.Run(name, func(t *testing.T) {
			svc, st, tr := newService(0)
			created := create(t, svc, "orders", "orders")
			created.Enabled = name != "enable"
			st.byName["orders"] = created
			st.afterRead = func() { delete(st.byName, "orders") }
			if _, err := changes(svc)[name](t); !errors.Is(err, domain.ErrNotFound) {
				t.Fatalf("the change crossed by a delete = %v, want domain.ErrNotFound", err)
			}
			if rec, written := st.byName["orders"]; written || st.replaced != 0 || len(tr.changes) != 1 {
				t.Fatalf("stored %+v after %d writes, audited %+v", rec, st.replaced, tr.changes)
			}
		})
	}
}

// A change that another request crosses, between its read and its write,
// does not undo what that request stored: it is made again on the
// subscription as it is then.
func TestAChangeIsMadeOnWhatAnotherRequestStoredMeanwhile(t *testing.T) {
	t.Run("an update crossed by a disable", func(t *testing.T) {
		svc, st, tr := newService(0)
		create(t, svc, "orders", "orders")
		st.afterRead = func() {
			disabled := st.byName["orders"]
			disabled.Enabled = false
			st.byName["orders"] = disabled
		}
		rec, err := changes(svc)["update"](t)
		if err != nil || rec.Enabled || rec.Topic != "invoices" || st.byName["orders"] != rec || st.replaced != 1 {
			t.Fatalf("updated %+v, %v; stored %+v after %d writes; want the new topic, still disabled", rec, err, st.byName["orders"], st.replaced)
		}
		if last := tr.changes[len(tr.changes)-1]; len(tr.changes) != 2 || last.Action != "subscription.update" || last.Detail["previous_topic"] != "orders" {
			t.Fatalf("audited %+v", tr.changes)
		}
	})
	t.Run("a disable crossed by an update", func(t *testing.T) {
		svc, st, _ := newService(0)
		create(t, svc, "orders", "orders")
		st.afterRead = func() {
			moved := st.byName["orders"]
			moved.Topic, moved.Ref.Function = "invoices", "fn2"
			st.byName["orders"] = moved
		}
		rec, err := changes(svc)["disable"](t)
		if err != nil || rec.Enabled || rec.Topic != "invoices" || rec.Ref.Function != "fn2" || st.byName["orders"] != rec {
			t.Fatalf("disabled %+v, %v; stored %+v; want the subscription as the update left it, disabled", rec, err, st.byName["orders"])
		}
	})
	t.Run("an enable crossed by an enable", func(t *testing.T) {
		svc, st, tr := newService(0)
		created := create(t, svc, "orders", "orders")
		created.Enabled = false
		st.byName["orders"] = created
		st.afterRead = func() {
			enabled := st.byName["orders"]
			enabled.Enabled = true
			st.byName["orders"] = enabled
		}
		rec, err := changes(svc)["enable"](t)
		if err != nil || !rec.Enabled || st.replaced != 0 || len(tr.changes) != 1 {
			t.Fatalf("enabled %+v, %v, after %d writes; audited %+v; want it as it is, with nothing written or audited", rec, err, st.replaced, tr.changes)
		}
	})
}

// A subscription that another request writes every time a change read it
// ends the change with an error, and the change writes nothing.
func TestAChangeGivesUpOnASubscriptionThatKeepsChanging(t *testing.T) {
	svc, st, tr := newService(0)
	create(t, svc, "orders", "orders")
	reads := 0
	var cross func()
	cross = func() {
		reads++
		changed := st.byName["orders"]
		changed.MaxConcurrency++
		st.byName["orders"] = changed
		st.afterRead = cross
	}
	st.afterRead = cross
	if _, err := changes(svc)["update"](t); code(err) != cserrors.CSStorageCASFailed {
		t.Fatalf("the update = %v, want %s", err, cserrors.CSStorageCASFailed)
	}
	if reads != changeAttempts || st.replaced != 0 || st.byName["orders"].Topic != "orders" || len(tr.changes) != 1 {
		t.Fatalf("%d reads and %d writes; stored %+v, audited %+v", reads, st.replaced, st.byName["orders"], tr.changes)
	}
}
