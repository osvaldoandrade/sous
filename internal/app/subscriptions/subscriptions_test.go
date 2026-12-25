package subscriptions

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// store keeps the subscriptions of one namespace, one per topic.
type store struct {
	byName map[string]domain.Subscription
	err    error
	// afterRead, when set, runs once after the next read of a subscription
	// by its name: what another request does between the read of a change
	// and its write.
	afterRead func()
	// replaced counts the writes that replaced a subscription.
	replaced int
}

// write stores rec unless another subscription has its topic.
func (s *store) write(rec domain.Subscription) error {
	if s.err != nil {
		return s.err
	}
	for _, other := range s.byName {
		if other.Topic == rec.Topic && other.Name != rec.Name {
			return domain.Exists("the topic has a subscription")
		}
	}
	s.byName[rec.Name] = rec
	return nil
}

func (s *store) CreateSubscriptionBinding(_ context.Context, rec domain.Subscription) error {
	if _, taken := s.byName[rec.Name]; taken {
		return domain.Exists("the name has a subscription")
	}
	return s.write(rec)
}

func (s *store) ReplaceSubscriptionBinding(_ context.Context, read, next domain.Subscription) error {
	if stored, ok := s.byName[read.Name]; !ok || stored != read {
		return domain.NotFound("subscription")
	}
	if err := s.write(next); err != nil {
		return err
	}
	s.replaced++
	return nil
}

func (s *store) GetSubscriptionBinding(_ context.Context, _, _, name string) (domain.Subscription, error) {
	rec, ok := s.byName[name]
	if cross := s.afterRead; cross != nil {
		s.afterRead = nil
		cross()
	}
	if !ok {
		return rec, domain.NotFound("subscription")
	}
	return rec, nil
}

func (s *store) ListSubscriptionBindings(context.Context, string, string) ([]domain.Subscription, error) {
	var out []domain.Subscription
	for _, rec := range s.byName {
		out = append(out, rec)
	}
	return out, s.err
}

func (s *store) DeleteSubscriptionBinding(_ context.Context, _, _, name string) error {
	if _, ok := s.byName[name]; !ok {
		return domain.NotFound("subscription")
	}
	delete(s.byName, name)
	return nil
}

type trail struct{ changes []audit.Change }

func (t *trail) Committed(_ context.Context, c audit.Change) { t.changes = append(t.changes, c) }

// onlyEquals accepts the empty filter and those of the form a == "b".
func onlyEquals(filter string) error {
	if filter != "" && !strings.Contains(filter, "==") {
		return errors.New("invalid filter expression")
	}
	return nil
}

func newService(pool int) (*Service, *store, *trail) {
	st, tr := &store{byName: map[string]domain.Subscription{}}, &trail{}
	return New(st, onlyEquals, tr, Options{PoolDefault: pool, Now: func() time.Time { return time.UnixMilli(7) }}), st, tr
}

func code(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

func TestCreateAppliesTheDefaults(t *testing.T) {
	svc, st, tr := newService(0)
	rec, err := svc.Create(t.Context(), "acme", "default", Request{Name: " orders ", Topic: " orders.created ", Filter: ` kind == "x" `, Ref: domain.Ref{Function: "fn1"}})
	if err != nil {
		t.Fatal(err)
	}
	if rec.Name != "orders" || rec.Topic != "orders.created" || rec.Filter != `kind == "x"` || rec.Mode != domain.SubscriptionModeOrdered ||
		rec.MaxConcurrency != 1 || !rec.Enabled || rec.CreatedAtMS != 7 || rec.Tenant != "acme" || rec.Namespace != "default" {
		t.Fatalf("created %+v", rec)
	}
	if _, ok := st.byName["orders"]; !ok {
		t.Fatal("not stored")
	}
	want := audit.Change{Tenant: "acme", Action: "subscription.create", Resource: "subscription://acme/default/orders"}
	if len(tr.changes) != 1 || tr.changes[0].Action != want.Action || tr.changes[0].Resource != want.Resource || tr.changes[0].Detail["topic"] != "orders.created" {
		t.Fatalf("audited %+v", tr.changes)
	}
}

func TestUnorderedTakesThePoolAndTheCap(t *testing.T) {
	for _, tc := range []struct{ pool, asked, want int }{
		{0, 0, defaultPool},
		{9, 0, 9},
		{9, 3, 3},
		{9, MaxConcurrencyCap + 1, MaxConcurrencyCap},
		{MaxConcurrencyCap * 2, 0, MaxConcurrencyCap},
	} {
		svc, _, _ := newService(tc.pool)
		rec, err := svc.Create(t.Context(), "acme", "default", Request{Name: "orders", Topic: "orders", Ref: domain.Ref{Function: "fn1"}, Mode: " unordered ", MaxConcurrency: tc.asked})
		if err != nil || rec.MaxConcurrency != tc.want {
			t.Errorf("pool %d, asked %d: %d, %v; want %d", tc.pool, tc.asked, rec.MaxConcurrency, err, tc.want)
		}
	}
}

func TestCreateRefusesBadRequests(t *testing.T) {
	ok := Request{Name: "orders", Topic: "orders", Ref: domain.Ref{Function: "fn1"}}
	for name, tc := range map[string]struct {
		change func(*Request)
		code   cserrors.Code
		says   string
	}{
		"name":     {func(r *Request) { r.Name = "ab" }, cserrors.CSValidationName, "invalid subscription name"},
		"topic":    {func(r *Request) { r.Topic = " " }, cserrors.CSValidationFailed, "invalid topic"},
		"long":     {func(r *Request) { r.Topic = strings.Repeat("t", maxTopicLength+1) }, cserrors.CSValidationFailed, "invalid topic"},
		"reserved": {func(r *Request) { r.Topic = "cs.invoke" }, cserrors.CSValidationFailed, "reserved for the platform"},
		"function": {func(r *Request) { r.Ref.Function = " " }, cserrors.CSValidationFailed, "ref.function is required"},
		"alias":    {func(r *Request) { r.Ref.Alias = "7" }, cserrors.CSValidationFailed, "invalid alias"},
		"version":  {func(r *Request) { r.Ref.Version = -1 }, cserrors.CSValidationFailed, "invalid ref.version"},
		"mode":     {func(r *Request) { r.Mode = "weird" }, cserrors.CSValidationFailed, "invalid mode"},
		"filter":   {func(r *Request) { r.Filter = "not a filter" }, cserrors.CSValidationFailed, "invalid filter expression"},
	} {
		req := ok
		tc.change(&req)
		svc, st, _ := newService(0)
		_, err := svc.Create(t.Context(), "acme", "default", req)
		if code(err) != tc.code || !strings.Contains(err.Error(), tc.says) || len(st.byName) != 0 {
			t.Errorf("%s: %v, want %s saying %q", name, err, tc.code, tc.says)
		}
	}
}

func TestTheStoreKeepsATopicToOneSubscription(t *testing.T) {
	svc, _, tr := newService(0)
	first := Request{Name: "first", Topic: "orders", Ref: domain.Ref{Function: "fn1"}}
	if _, err := svc.Create(t.Context(), "acme", "default", first); err != nil {
		t.Fatal(err)
	}
	second := first
	second.Name = "second"
	if _, err := svc.Create(t.Context(), "acme", "default", second); !errors.Is(err, domain.ErrExists) {
		t.Fatalf("a second subscription of the topic = %v", err)
	}
	if len(tr.changes) != 1 {
		t.Fatalf("audited %+v", tr.changes)
	}
}

func TestReadListAndDelete(t *testing.T) {
	svc, _, tr := newService(0)
	list, next, err := svc.List(t.Context(), "acme", "default", firstPage)
	if raw, _ := json.Marshal(list); err != nil || string(raw) != "[]" || next != "" {
		t.Fatalf("no subscriptions = %s, %q, %v", raw, next, err)
	}
	if _, err := svc.Create(t.Context(), "acme", "default", Request{Name: "orders", Topic: "orders", Ref: domain.Ref{Function: "fn1"}}); err != nil {
		t.Fatal(err)
	}
	if rec, err := svc.Get(t.Context(), "acme", "default", "orders"); err != nil || rec.Name != "orders" {
		t.Fatalf("Get = %+v, %v", rec, err)
	}
	if list, next, _ := svc.List(t.Context(), "acme", "default", firstPage); len(list) != 1 || next != "" {
		t.Fatalf("List = %+v, %q", list, next)
	}
	if err := svc.Delete(t.Context(), "acme", "default", "orders"); err != nil {
		t.Fatal(err)
	}
	if last := tr.changes[len(tr.changes)-1]; last.Action != "subscription.delete" || last.Resource != "subscription://acme/default/orders" {
		t.Fatalf("audited %+v", tr.changes)
	}
	if _, err := svc.Get(t.Context(), "acme", "default", "orders"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Get after the delete = %v", err)
	}
	for _, call := range []func() error{
		func() error { _, err := svc.Get(t.Context(), "acme", "default", ""); return err },
		func() error { return svc.Delete(t.Context(), "acme", "default", "") },
	} {
		if err := call(); code(err) != cserrors.CSValidationName {
			t.Fatalf("no name = %v", err)
		}
	}
}

// A subscription is created once: creating one whose name is taken is
// 409 CS_ALREADY_EXISTS and changes nothing. Changing it is Update's job.
func TestCreateRefusesANameThatIsTaken(t *testing.T) {
	svc, st, tr := newService(0)
	if _, err := svc.Create(t.Context(), "acme", "default", Request{Name: "orders", Topic: "orders.created", Ref: domain.Ref{Function: "fn1"}}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Create(t.Context(), "acme", "default", Request{Name: "orders", Topic: "orders.paid", Ref: domain.Ref{Function: "fn2"}})
	if code(err) != cserrors.CSAlreadyExists || !errors.Is(err, domain.ErrExists) {
		t.Fatalf("a second create of the name: %v", err)
	}
	if rec := st.byName["orders"]; rec.Topic != "orders.created" || rec.Ref.Function != "fn1" || len(tr.changes) != 1 {
		t.Fatalf("the refused create changed %+v, audited %d", rec, len(tr.changes))
	}
}
