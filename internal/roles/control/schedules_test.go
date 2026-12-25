package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// queueOfSchedules stands for the schedules codeQ keeps, with a record of
// what was asked of it.
type queueOfSchedules struct {
	mu        sync.Mutex
	schedules map[string]messaging.Schedule
	calls     []string
	refuse    error
}

func (q *queueOfSchedules) broker() *testutil.FakeMessaging {
	return &testutil.FakeMessaging{
		PutScheduleFn: func(_ context.Context, s messaging.Schedule) error {
			q.mu.Lock()
			defer q.mu.Unlock()
			q.calls = append(q.calls, "put "+s.Name)
			if q.refuse != nil {
				return q.refuse
			}
			q.schedules[s.Name] = s
			return nil
		},
		DeleteScheduleFn: func(_ context.Context, name string) error {
			q.mu.Lock()
			defer q.mu.Unlock()
			q.calls = append(q.calls, "delete "+name)
			if q.refuse != nil {
				return q.refuse
			}
			delete(q.schedules, name)
			return nil
		},
		ListSchedulesFn: func(context.Context) ([]messaging.Schedule, error) {
			q.mu.Lock()
			defer q.mu.Unlock()
			if q.refuse != nil {
				return nil, q.refuse
			}
			out := make([]messaging.Schedule, 0, len(q.schedules))
			for _, s := range q.schedules {
				// A list carries the rule, not the message.
				out = append(out, messaging.Schedule{Name: s.Name, Rule: s.Rule, Timezone: s.Timezone, Paused: s.Paused})
			}
			return out, nil
		},
	}
}

func (q *queueOfSchedules) took() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	calls := q.calls
	q.calls = nil
	sort.Strings(calls)
	return calls
}

type scheduleAPI struct {
	t     *testing.T
	queue *queueOfSchedules
	store *cefasdb.Store
	s     *server
	http  *httptest.Server
}

func newScheduleAPI(t *testing.T) *scheduleAPI {
	t.Helper()
	a := &scheduleAPI{t: t, queue: &queueOfSchedules{schedules: map[string]messaging.Schedule{}}, store: newStorage(t)}
	a.s = &server{store: a.store, broker: a.queue.broker(), logger: observability.NewLoggerWithWriter("test", io.Discard)}
	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			tenant := strings.Split(req.URL.Path, "/")[3]
			p := authz.Principal{Sub: "ana", Tenant: tenant, Roles: []string{"cs:schedule:create", "cs:schedule:delete"}}
			next.ServeHTTP(w, req.WithContext(authz.WithPrincipal(req.Context(), p)))
		})
	})
	r.Post("/v1/tenants/{tenant}/namespaces/{namespace}/schedules", a.s.createSchedule)
	r.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}", a.s.deleteSchedule)
	a.http = httptest.NewServer(r)
	t.Cleanup(a.http.Close)
	return a
}

func (a *scheduleAPI) do(method, path string, body any) (int, string) {
	a.t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(method, a.http.URL+"/v1/tenants/acme-dev/namespaces/default/schedules"+path, bytes.NewReader(raw))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(answer)
}

func (a *scheduleAPI) stored(name string) (domain.Schedule, bool) {
	a.t.Helper()
	rec, err := a.store.GetSchedule(context.Background(), "acme-dev", "default", name)
	if errors.Is(err, persistence.ErrNotFound) {
		return rec, false
	}
	if err != nil {
		a.t.Fatal(err)
	}
	return rec, true
}

var nightly = map[string]any{"name": "nightly", "cron": "0 3 * * *", "tz": "America/Sao_Paulo", "ref": map[string]any{"function": "report", "alias": "prod"}}

// Creating a schedule makes the queue produce its ticks; deleting it stops
// them.
func TestSchedulesLiveOnTheQueue(t *testing.T) {
	a := newScheduleAPI(t)
	name := cronpkg.QueueName("acme-dev", "default", "nightly")
	if status, body := a.do(http.MethodPost, "", nightly); status != http.StatusCreated {
		t.Fatalf("create: %d %s", status, body)
	}
	queued, ok := a.queue.schedules[name]
	if !ok || queued.Rule != "0 3 * * *" || queued.Timezone != "America/Sao_Paulo" || queued.Paused || queued.Tenant != "acme-dev" ||
		queued.Body != (cronpkg.Tick{Tenant: "acme-dev", Namespace: "default", Name: "nightly"}) {
		t.Fatalf("the schedule on the queue = %+v", a.queue.schedules)
	}
	if rec, ok := a.stored("nightly"); !ok || rec.Cron != "0 3 * * *" || !rec.Enabled {
		t.Fatalf("the record = %+v, %v", rec, ok)
	}
	if status, body := a.do(http.MethodPost, "", map[string]any{"name": "often", "every_seconds": 30, "ref": map[string]any{"function": "poll", "alias": "prod"}}); status != http.StatusCreated {
		t.Fatalf("create an interval schedule: %d %s", status, body)
	}
	if often := a.queue.schedules[cronpkg.QueueName("acme-dev", "default", "often")]; often.Rule != "@every 30s" {
		t.Fatalf("the interval schedule on the queue = %+v", often)
	}
	a.queue.took()

	if status, body := a.do(http.MethodDelete, "/nightly", nil); status != http.StatusNoContent {
		t.Fatalf("delete: %d %s", status, body)
	}
	if _, still := a.queue.schedules[name]; still {
		t.Fatal("the queue still produces the ticks of the deleted schedule")
	}
	if _, still := a.stored("nightly"); still {
		t.Fatal("the record of the deleted schedule is still there")
	}
	if calls := a.queue.took(); !slices.Equal(calls, []string{"delete " + name}) {
		t.Fatalf("the queue was asked: %v", calls)
	}
}

// A taken name answers 409, as for subscriptions and worker bindings, and
// leaves the schedule that has it as it was.
func TestATakenScheduleNameIsAConflict(t *testing.T) {
	a := newScheduleAPI(t)
	if status, body := a.do(http.MethodPost, "", nightly); status != http.StatusCreated {
		t.Fatalf("create: %d %s", status, body)
	}
	a.queue.took()
	other := map[string]any{"name": "nightly", "cron": "0 4 * * *", "ref": map[string]any{"function": "other", "alias": "prod"}}
	status, body := a.do(http.MethodPost, "", other)
	if status != http.StatusConflict || !strings.Contains(body, `"CS_ALREADY_EXISTS"`) {
		t.Fatalf("create a taken name: %d %s", status, body)
	}
	if calls := a.queue.took(); len(calls) != 0 {
		t.Fatalf("the queue was asked: %v", calls)
	}
	if rec, ok := a.stored("nightly"); !ok || rec.Cron != "0 3 * * *" || rec.Ref.Function != "report" {
		t.Fatalf("the record = %+v, %v", rec, ok)
	}
}

// The queue is the judge of the rule. What it refuses is not stored.
func TestAScheduleTheQueueRefusesIsNotCreated(t *testing.T) {
	a := newScheduleAPI(t)
	a.queue.refuse = cserrors.New(cserrors.CSValidationFailed, "the schedule is not valid: day-of-week 7 is out of range")
	status, body := a.do(http.MethodPost, "", nightly)
	if status != http.StatusBadRequest || !strings.Contains(body, "day-of-week 7") {
		t.Fatalf("create: %d %s", status, body)
	}
	if _, stored := a.stored("nightly"); stored {
		t.Fatal("a schedule the queue refused was stored")
	}
	// A queue that is down is not a reason either.
	a.queue.refuse = cserrors.New(cserrors.CSCodeQUnavailable, "codeQ is not ready")
	if status, _ := a.do(http.MethodPost, "", nightly); status != http.StatusServiceUnavailable {
		t.Fatalf("create with the queue down: %d", status)
	}
	if _, stored := a.stored("nightly"); stored {
		t.Fatal("a schedule was stored without its ticks")
	}
}

// A schedule is deleted even when the queue cannot be told: the tick that
// finds no record and the reconciliation both clean up after it.
func TestDeletingDoesNotWaitForTheQueue(t *testing.T) {
	a := newScheduleAPI(t)
	if status, body := a.do(http.MethodPost, "", nightly); status != http.StatusCreated {
		t.Fatalf("create: %d %s", status, body)
	}
	a.queue.refuse = cserrors.New(cserrors.CSCodeQUnavailable, "codeQ is not ready")
	if status, body := a.do(http.MethodDelete, "/nightly", nil); status != http.StatusNoContent {
		t.Fatalf("delete with the queue down: %d %s", status, body)
	}
	if _, still := a.stored("nightly"); still {
		t.Fatal("the record is still there")
	}
	a.queue.refuse = nil
	if err := a.s.scheduleService().ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(a.queue.schedules) != 0 {
		t.Fatalf("after the reconciliation the queue holds %v", a.queue.schedules)
	}
}

// The reconciliation makes the queue produce ticks for exactly the schedules
// on record. It is also what gives the schedules of an installation that had
// its own scheduler their rules on the queue.
func TestReconciliationBringsTheQueueInLineWithTheRecords(t *testing.T) {
	a := newScheduleAPI(t)
	ctx := t.Context()
	put := func(rec domain.Schedule) string {
		rec.Tenant, rec.Namespace = "acme-dev", "default"
		if err := a.store.PutSchedule(ctx, rec); err != nil {
			t.Fatal(err)
		}
		return cronpkg.QueueName(rec.Tenant, rec.Namespace, rec.Name)
	}
	missing := put(domain.Schedule{Name: "missing", EverySeconds: 60, Enabled: true})
	changed := put(domain.Schedule{Name: "changed", EverySeconds: 120, Enabled: true})
	inLine := put(domain.Schedule{Name: "in-line", Kind: "cron", Cron: "0 * * * *", TZ: "UTC", Enabled: true})
	disabled := put(domain.Schedule{Name: "disabled", EverySeconds: 60})
	orphan := cronpkg.QueueName("acme-dev", "default", "deleted-long-ago")
	a.queue.schedules = map[string]messaging.Schedule{
		changed:           {Name: changed, Rule: "@every 60s"},
		inLine:            {Name: inLine, Rule: "0 * * * *", Timezone: "UTC"},
		disabled:          {Name: disabled, Rule: "@every 60s"},
		orphan:            {Name: orphan, Rule: "@every 5s"},
		"somebody-elses":  {Name: "somebody-elses", Rule: "@daily"},
		"cs-not-a-digest": {Name: "cs-not-a-digest", Rule: "@daily"},
	}
	if err := a.s.scheduleService().ReconcileOnce(ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{"delete " + orphan, "put " + changed, "put " + disabled, "put " + missing}
	sort.Strings(want)
	if calls := a.queue.took(); !slices.Equal(calls, want) {
		t.Fatalf("the queue was asked\n%v\nwant\n%v", calls, want)
	}
	q := a.queue.schedules
	if q[missing].Rule != "@every 60s" || q[changed].Rule != "@every 120s" || !q[disabled].Paused || q[inLine].Rule != "0 * * * *" {
		t.Fatalf("the queue after the reconciliation = %+v", q)
	}
	if _, kept := q["somebody-elses"]; !kept {
		t.Fatal("a schedule that is not Sous's was deleted")
	}
	// In line, there is nothing to ask.
	if err := a.s.scheduleService().ReconcileOnce(ctx); err != nil || len(a.queue.took()) != 0 {
		t.Fatalf("a second reconciliation asked the queue again (%v)", err)
	}

	a.queue.refuse = cserrors.New(cserrors.CSCodeQUnavailable, "codeQ is not ready")
	if err := a.s.scheduleService().ReconcileOnce(ctx); err == nil {
		t.Fatal("a reconciliation without the queue reported no error")
	}
	// The queue lists its schedules but takes no change: that is reported
	// too, so that the next round tries again.
	a.queue.refuse = nil
	put(domain.Schedule{Name: "one-more", EverySeconds: 60, Enabled: true})
	a.s.broker.(*testutil.FakeMessaging).PutScheduleFn = func(context.Context, messaging.Schedule) error {
		return cserrors.New(cserrors.CSCodeQPublishFailed, "no")
	}
	if err := a.s.scheduleService().ReconcileOnce(ctx); err == nil {
		t.Fatal("a reconciliation that could not set a schedule reported no error")
	}
}

// Two creates of one name at once: one stores its schedule and the other is
// told that the name is taken. A check made before the write sees neither,
// so only the write itself can tell. The queue is left with the rule of the
// schedule that was stored, whichever request it heard from last.
func TestConcurrentCreatesOfOneScheduleNameStoreOne(t *testing.T) {
	a := newScheduleAPI(t)
	a.s.store = &crossedStore{Store: a.store, afterRead: meeting(2)}
	type answer struct {
		cron   string
		status int
		body   string
	}
	answers := make(chan answer, 2)
	for _, cron := range []string{"0 3 * * *", "0 4 * * *"} {
		go func() {
			raw, _ := json.Marshal(map[string]any{"name": "nightly", "cron": cron, "ref": map[string]any{"function": "report", "alias": "prod"}})
			resp, err := http.Post(a.http.URL+"/v1/tenants/acme-dev/namespaces/default/schedules", "application/json", bytes.NewReader(raw))
			if err != nil {
				answers <- answer{cron: cron, body: err.Error()}
				return
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			answers <- answer{cron: cron, status: resp.StatusCode, body: string(body)}
		}()
	}
	var created, refused []answer
	for range 2 {
		select {
		case got := <-answers:
			switch got.status {
			case http.StatusCreated:
				created = append(created, got)
			case http.StatusConflict:
				refused = append(refused, got)
			default:
				t.Fatalf("a create answered %d %s", got.status, got.body)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the creates did not finish")
		}
	}
	if len(created) != 1 || len(refused) != 1 || !strings.Contains(refused[0].body, `"CS_ALREADY_EXISTS"`) {
		t.Fatalf("two creates of one name at once: created %+v, refused %+v; want one 201 and one 409 CS_ALREADY_EXISTS", created, refused)
	}
	if rec, ok := a.stored("nightly"); !ok || rec.Cron != created[0].cron {
		t.Fatalf("the record = %+v, %v; want the schedule that was answered 201, %s", rec, ok, created[0].cron)
	}
	if queued := a.queue.schedules[cronpkg.QueueName("acme-dev", "default", "nightly")]; queued.Rule != created[0].cron {
		t.Fatalf("the rule on the queue = %q; want the one of the schedule that was stored, %q", queued.Rule, created[0].cron)
	}
}
