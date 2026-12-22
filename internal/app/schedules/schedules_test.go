package schedules

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/scheduler"
)

type store struct {
	records map[string]domain.Schedule
	listErr error
}

func (s *store) PutSchedule(_ context.Context, rec domain.Schedule) error {
	s.records[rec.Name] = rec
	return nil
}

func (s *store) GetSchedule(_ context.Context, _, _, name string) (domain.Schedule, error) {
	rec, ok := s.records[name]
	if !ok {
		return domain.Schedule{}, domain.NotFound("schedule")
	}
	return rec, nil
}

func (s *store) DeleteSchedule(_ context.Context, _, _, name string) error {
	if _, ok := s.records[name]; !ok {
		return domain.NotFound("schedule")
	}
	delete(s.records, name)
	return nil
}

func (s *store) ListAllSchedules(context.Context) ([]domain.Schedule, error) {
	var out []domain.Schedule
	for _, rec := range s.records {
		out = append(out, rec)
	}
	return out, s.listErr
}

type queue struct {
	rules  map[string]scheduler.Rule
	calls  []string
	refuse error
}

func (q *queue) PutRule(_ context.Context, rec domain.Schedule) error {
	r := scheduler.RuleOf(rec)
	q.calls = append(q.calls, "put "+rec.Name)
	if q.refuse != nil {
		return q.refuse
	}
	q.rules[r.Name] = r
	return nil
}

func (q *queue) DeleteRule(_ context.Context, name string) error {
	q.calls = append(q.calls, "delete "+name)
	if q.refuse != nil {
		return q.refuse
	}
	delete(q.rules, name)
	return nil
}

func (q *queue) Rules(context.Context) ([]scheduler.Rule, error) {
	if q.refuse != nil {
		return nil, q.refuse
	}
	var out []scheduler.Rule
	for _, r := range q.rules {
		out = append(out, r)
	}
	return out, nil
}

func (q *queue) took() []string {
	calls := q.calls
	q.calls = nil
	sort.Strings(calls)
	return calls
}

type trail struct{ changes []audit.Change }

func (t *trail) Committed(_ context.Context, c audit.Change) { t.changes = append(t.changes, c) }

type logger struct {
	mu    sync.Mutex
	lines []string
}

func (l *logger) Info(_ context.Context, m string) { l.add("info " + m) }
func (l *logger) Warn(_ context.Context, m string) { l.add("warn " + m) }

func (l *logger) add(line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
}

func (l *logger) said() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lines)
}

type fixture struct {
	store *store
	queue *queue
	trail *trail
	log   *logger
	svc   *Service
}

func newFixture() *fixture {
	f := &fixture{
		store: &store{records: map[string]domain.Schedule{}},
		queue: &queue{rules: map[string]scheduler.Rule{}},
		trail: &trail{},
		log:   &logger{},
	}
	f.svc = New(f.store, f.queue, f.trail, f.log, func() time.Time { return time.UnixMilli(42) })
	return f
}

var nightly = Request{Name: " nightly ", Cron: "0 3 * * *", TZ: "UTC", Ref: domain.Ref{Function: "report", Alias: "prod"}}

func TestCreateAsksTheQueueThenStores(t *testing.T) {
	f := newFixture()
	rec, err := f.svc.Create(t.Context(), "acme", "default", nightly)
	if err != nil {
		t.Fatal(err)
	}
	want := domain.Schedule{
		Tenant: "acme", Namespace: "default", Name: "nightly", OverlapPolicy: OverlapSkip, Ref: nightly.Ref,
		Enabled: true, CreatedAtMS: 42, Kind: KindCron, Cron: "0 3 * * *", TZ: "UTC",
	}
	if rec != want || f.store.records["nightly"] != want {
		t.Fatalf("created %+v, stored %+v, want %+v", rec, f.store.records["nightly"], want)
	}
	if r := f.queue.rules[scheduler.QueueName("acme", "default", "nightly")]; r.Rule != "0 3 * * *" || r.Paused {
		t.Fatalf("the rule on the queue = %+v", r)
	}
	if len(f.trail.changes) != 1 || f.trail.changes[0].Action != "schedule.create" || f.trail.changes[0].Resource != "schedule://acme/default/nightly" {
		t.Fatalf("audited %+v", f.trail.changes)
	}
}

// A second schedule under a name would replace the first, its rule and its
// ticks, so a taken name is refused before the queue is asked.
func TestCreateRefusesANameThatIsTaken(t *testing.T) {
	f := newFixture()
	first, err := f.svc.Create(t.Context(), "acme", "default", nightly)
	if err != nil {
		t.Fatal(err)
	}
	f.queue.took()
	other := nightly
	other.Cron, other.Ref = "0 4 * * *", domain.Ref{Function: "other", Alias: "prod"}
	if _, err := f.svc.Create(t.Context(), "acme", "default", other); !errors.Is(err, domain.ErrExists) {
		t.Fatalf("the second Create = %v, want domain.ErrExists", err)
	}
	if calls := f.queue.took(); len(calls) != 0 {
		t.Fatalf("the queue was asked %v", calls)
	}
	if f.store.records["nightly"] != first || len(f.trail.changes) != 1 {
		t.Fatalf("stored %+v, audited %+v", f.store.records["nightly"], f.trail.changes)
	}
}

func TestWhatTheQueueRefusesIsNotStored(t *testing.T) {
	f := newFixture()
	f.queue.refuse = cserrors.New(cserrors.CSValidationFailed, "day-of-week 7 is out of range")
	if _, err := f.svc.Create(t.Context(), "acme", "default", nightly); !errors.Is(err, f.queue.refuse) {
		t.Fatalf("Create = %v, want the queue's refusal", err)
	}
	if len(f.store.records) != 0 || len(f.trail.changes) != 0 {
		t.Fatalf("stored %v, audited %v", f.store.records, f.trail.changes)
	}
}

func TestAnInvalidRequestReachesNothing(t *testing.T) {
	f := newFixture()
	bad := nightly
	bad.EverySeconds = 30
	_, err := f.svc.Create(t.Context(), "acme", "default", bad)
	var csErr *cserrors.CSError
	if !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed || len(f.queue.calls) != 0 {
		t.Fatalf("Create = %v, queue asked %v", err, f.queue.calls)
	}
}

func TestDeleteDoesNotWaitForTheQueue(t *testing.T) {
	f := newFixture()
	if _, err := f.svc.Create(t.Context(), "acme", "default", nightly); err != nil {
		t.Fatal(err)
	}
	f.queue.refuse = cserrors.New(cserrors.CSCodeQUnavailable, "down")
	if err := f.svc.Delete(t.Context(), "acme", "default", "nightly"); err != nil {
		t.Fatal(err)
	}
	if said := f.log.said(); len(said) != 1 || !strings.HasPrefix(said[0], "warn the queue still produces the ticks of a deleted schedule") {
		t.Fatalf("logged %v", said)
	}
	if last := f.trail.changes[len(f.trail.changes)-1]; last.Action != "schedule.delete" {
		t.Fatalf("audited %+v", f.trail.changes)
	}
	if err := f.svc.Delete(t.Context(), "acme", "default", "nightly"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("deleting again = %v, want not found", err)
	}
	var csErr *cserrors.CSError
	if err := f.svc.Delete(t.Context(), "acme", "default", "a/b"); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationName {
		t.Fatalf("deleting a/b = %v", err)
	}
}

func TestReconcileOncePutsWhatIsOffAndDeletesOrphans(t *testing.T) {
	f := newFixture()
	ctx := t.Context()
	put := func(rec domain.Schedule) string {
		rec.Tenant, rec.Namespace = "acme", "default"
		f.store.records[rec.Name] = rec
		return scheduler.QueueName(rec.Tenant, rec.Namespace, rec.Name)
	}
	put(domain.Schedule{Name: "missing", EverySeconds: 60, Enabled: true})
	changed := put(domain.Schedule{Name: "changed", EverySeconds: 120, Enabled: true})
	inLine := put(domain.Schedule{Name: "in-line", EverySeconds: 60, Enabled: true})
	orphan := scheduler.QueueName("acme", "default", "gone")
	f.queue.rules = map[string]scheduler.Rule{
		changed:  {Name: changed, Rule: "@every 60s"},
		inLine:   {Name: inLine, Rule: "@every 60s"},
		orphan:   {Name: orphan, Rule: "@every 5s"},
		"others": {Name: "others", Rule: "@daily"},
	}
	if err := f.svc.ReconcileOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := f.queue.took(), []string{"delete " + orphan, "put changed", "put missing"}; !slices.Equal(got, want) {
		t.Fatalf("the queue was asked %v, want %v", got, want)
	}
	if _, kept := f.queue.rules["others"]; !kept {
		t.Fatal("a rule that is not Sous's was deleted")
	}
	f.store.listErr = errors.New("storage down")
	if err := f.svc.ReconcileOnce(ctx); err == nil || len(f.queue.took()) != 0 {
		t.Fatalf("a reconciliation without the records = %v", err)
	}
}

// flaky fails its first lists of the records.
type flaky struct {
	*store
	mu       sync.Mutex
	failures int
}

func (f *flaky) ListAllSchedules(ctx context.Context) ([]domain.Schedule, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures > 0 {
		f.failures--
		return nil, errors.New("storage down")
	}
	return f.store.ListAllSchedules(ctx)
}

// The loop says once that it cannot follow the records, and once that it
// does again.
func TestReconcileLogsWhenItStopsAndStartsFollowing(t *testing.T) {
	f := newFixture()
	records := &flaky{store: f.store, failures: 3}
	svc := New(records, f.queue, nil, f.log, nil)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.Reconcile(ctx, time.Millisecond)
	}()
	waitFor(t, func() bool { return len(f.log.said()) == 2 })
	time.Sleep(10 * time.Millisecond)
	cancel()
	<-done
	said := f.log.said()
	if len(said) != 2 || !strings.HasPrefix(said[0], "warn cannot bring the schedules") || !strings.HasPrefix(said[1], "info the schedules of the queue are in line") {
		t.Fatalf("logged %v", said)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}
