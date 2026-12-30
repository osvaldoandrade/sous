package schedules

import (
	"context"
	"errors"
	"reflect"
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

// store keeps the schedules of one namespace. Like the storage, it answers
// no call of a caller that went away.
type store struct {
	records map[string]domain.Schedule
	listErr error
	// writeErr fails the writes of a record.
	writeErr error
	// landsLate makes a write that fails happen all the same, after its
	// failure was answered: at the next read of a schedule, or when the test
	// calls land.
	landsLate bool
	late      func()
	// readErr, when set, fails the next read of a schedule by its name,
	// once.
	readErr error
	// afterRead, when set, runs once after the next read of a schedule by
	// its name: what another request does between the read of an update and
	// its write.
	afterRead func()
	// onList, when set, runs once when the schedules are next listed, before
	// they are read, and afterList once after they were read.
	onList    func()
	afterList func()
}

// fail is what a write answers while writeErr is set. With landsLate, the
// write it failed is still to happen.
func (s *store) fail(rec domain.Schedule) error {
	if s.landsLate {
		s.late = func() { s.records[rec.Name] = rec }
		s.afterRead = s.land
	}
	return s.writeErr
}

// land makes the write that failed late happen, once.
func (s *store) land() {
	if write := s.late; write != nil {
		s.late = nil
		write()
	}
}

func (s *store) ReplaceSchedule(ctx context.Context, read, next domain.Schedule) error {
	switch stored, ok := s.records[read.Name]; {
	case ctx.Err() != nil:
		return ctx.Err()
	case s.writeErr != nil:
		return s.fail(next)
	case !ok || !reflect.DeepEqual(stored, read):
		return domain.NotFound("schedule")
	}
	s.records[next.Name] = next
	return nil
}

func (s *store) CreateSchedule(ctx context.Context, rec domain.Schedule) error {
	switch _, taken := s.records[rec.Name]; {
	case ctx.Err() != nil:
		return ctx.Err()
	case s.writeErr != nil:
		return s.fail(rec)
	case taken:
		return domain.Exists("schedule already exists")
	}
	s.records[rec.Name] = rec
	return nil
}

func (s *store) GetSchedule(ctx context.Context, _, _, name string) (domain.Schedule, error) {
	if err := ctx.Err(); err != nil {
		return domain.Schedule{}, err
	}
	if err := s.readErr; err != nil {
		s.readErr = nil
		return domain.Schedule{}, err
	}
	rec, ok := s.records[name]
	if cross := s.afterRead; cross != nil {
		s.afterRead = nil
		cross()
	}
	if !ok {
		return domain.Schedule{}, domain.NotFound("schedule")
	}
	return rec, nil
}

func (s *store) DeleteSchedule(ctx context.Context, _, _, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := s.records[name]; !ok {
		return domain.NotFound("schedule")
	}
	delete(s.records, name)
	return nil
}

func (s *store) ListAllSchedules(ctx context.Context) ([]domain.Schedule, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cross := s.onList; cross != nil {
		s.onList = nil
		cross()
	}
	var out []domain.Schedule
	for _, rec := range s.records {
		out = append(out, rec)
	}
	if cross := s.afterList; cross != nil {
		s.afterList = nil
		cross()
	}
	return out, s.listErr
}

// queue keeps the rules of the schedules. Like the queue, it answers no call
// of a caller that went away.
type queue struct {
	rules  map[string]scheduler.Rule
	calls  []string
	refuse error
	// onPut, when set, runs once when the next rule arrives, before it is
	// taken: what another request does meanwhile.
	onPut func()
	// onRules, when set, runs once when the rules are next listed, before
	// they are read.
	onRules func()
}

func (q *queue) PutRule(ctx context.Context, rec domain.Schedule) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cross := q.onPut; cross != nil {
		q.onPut = nil
		cross()
	}
	r := scheduler.RuleOf(rec)
	q.calls = append(q.calls, "put "+rec.Name)
	if q.refuse != nil {
		return q.refuse
	}
	q.rules[r.Name] = r
	return nil
}

func (q *queue) DeleteRule(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.calls = append(q.calls, "delete "+name)
	if q.refuse != nil {
		return q.refuse
	}
	delete(q.rules, name)
	return nil
}

func (q *queue) Rules(ctx context.Context) ([]scheduler.Rule, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cross := q.onRules; cross != nil {
		q.onRules = nil
		cross()
	}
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

// A create finds the name free and, before it stores its record, another
// create of the name stores its own. The first is refused like any taken
// name, and the queue, which took the rules of both, is left with the rule
// of the schedule that was stored.
func TestCreateThatLosesTheNameLeavesTheRuleOfTheScheduleThatHasIt(t *testing.T) {
	f := newFixture()
	winner := domain.Schedule{
		Tenant: "acme", Namespace: "default", Name: "nightly", OverlapPolicy: OverlapSkip, Ref: domain.Ref{Function: "other", Alias: "prod"},
		Enabled: true, CreatedAtMS: 41, Kind: KindCron, Cron: "0 4 * * *", TZ: "UTC",
	}
	name := scheduler.QueueName("acme", "default", "nightly")
	f.queue.onPut = func() {
		f.queue.rules[name] = scheduler.RuleOf(winner)
		f.store.records["nightly"] = winner
	}
	_, err := f.svc.Create(t.Context(), "acme", "default", nightly)
	var csErr *cserrors.CSError
	if !errors.Is(err, domain.ErrExists) || !errors.As(err, &csErr) || csErr.Code != cserrors.CSAlreadyExists {
		t.Fatalf("the create that lost the name = %v, want domain.ErrExists as CS_ALREADY_EXISTS", err)
	}
	if f.store.records["nightly"] != winner || len(f.trail.changes) != 0 {
		t.Fatalf("stored %+v, audited %+v", f.store.records["nightly"], f.trail.changes)
	}
	if r := f.queue.rules[name]; r != scheduler.RuleOf(winner) {
		t.Fatalf("the rule on the queue = %+v, want the one of the schedule that was stored, %+v", r, scheduler.RuleOf(winner))
	}
}

// The queue took the rule and the storage failed to answer for the record:
// the create fails and leaves the rule where it is, since the record may
// have been stored all the same. When it was not, the rule has no record,
// and the reconciliation removes it.
func TestCreateThatCannotStoreLeavesItsRuleToTheReconciliation(t *testing.T) {
	f := newFixture()
	f.store.writeErr = cserrors.New(cserrors.CSStorageWriteFailed, "down")
	if _, err := f.svc.Create(t.Context(), "acme", "default", nightly); !errors.Is(err, f.store.writeErr) {
		t.Fatalf("Create = %v, want the failure of the storage", err)
	}
	if got, want := f.queue.took(), []string{"put nightly"}; !slices.Equal(got, want) {
		t.Fatalf("the queue was asked %v, want %v", got, want)
	}
	if len(f.queue.rules) != 1 || len(f.store.records) != 0 || len(f.trail.changes) != 0 || len(f.log.said()) != 0 {
		t.Fatalf("the queue holds %v, the storage %v, the audit %v, the log %v", f.queue.rules, f.store.records, f.trail.changes, f.log.said())
	}
	if err := f.svc.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.queue.rules) != 0 {
		t.Fatalf("after the reconciliation the queue holds %v", f.queue.rules)
	}
}

// A write that failed for its caller may still happen. The create then left
// a schedule with its rule: it must not have taken the rule away meanwhile.
func TestCreateWhoseRecordIsStoredAfterAllKeepsItsRule(t *testing.T) {
	f := newFixture()
	f.store.writeErr, f.store.landsLate = cserrors.New(cserrors.CSStorageUnavailable, "no answer in time"), true
	if _, err := f.svc.Create(t.Context(), "acme", "default", nightly); !errors.Is(err, f.store.writeErr) {
		t.Fatalf("Create = %v, want the failure of the storage", err)
	}
	f.store.land()
	rec, stored := f.store.records["nightly"]
	if !stored || f.rule() != scheduler.RuleOf(rec) {
		t.Fatalf("stored %+v (%v); the queue has %+v, want the rule of the record", rec, stored, f.queue.rules)
	}
	f.queue.took()
	if err := f.svc.ReconcileOnce(t.Context()); err != nil || len(f.queue.took()) != 0 {
		t.Fatalf("the reconciliation found the queue out of line (%v)", err)
	}
}

// refusesAfterTheFirstPut is a queue that takes one rule and then refuses
// every call with err, while err is set.
type refusesAfterTheFirstPut struct {
	*queue
	err  error
	took bool
}

func (q *refusesAfterTheFirstPut) PutRule(ctx context.Context, rec domain.Schedule) error {
	if q.took && q.err != nil {
		return q.err
	}
	q.took = true
	return q.queue.PutRule(ctx, rec)
}

func (q *refusesAfterTheFirstPut) DeleteRule(ctx context.Context, name string) error {
	if q.took && q.err != nil {
		return q.err
	}
	return q.queue.DeleteRule(ctx, name)
}

// often is what the tests change the schedule nightly to: an interval, with
// another overlap policy, function and payload.
var often = Request{
	Name: "ignored", EverySeconds: 30, OverlapPolicy: OverlapQueue, Ref: domain.Ref{Function: "poll", Version: 3},
	Payload: map[string]any{"from": "update"}, JitterMs: 500,
}

// stored puts a schedule on record and its rule on the queue, as a create
// did before: a cron schedule made at 7, enabled or not.
func (f *fixture) stored(enabled bool) domain.Schedule {
	rec := domain.Schedule{
		Tenant: "acme", Namespace: "default", Name: "nightly", OverlapPolicy: OverlapSkip, Ref: domain.Ref{Function: "report", Alias: "prod"},
		Payload: "nightly", Enabled: enabled, CreatedAtMS: 7, Kind: KindCron, Cron: "0 3 * * *", TZ: "UTC",
	}
	f.store.records[rec.Name] = rec
	f.queue.rules[scheduler.RuleOf(rec).Name] = scheduler.RuleOf(rec)
	return rec
}

// rule is the rule the queue has for the schedule nightly.
func (f *fixture) rule() scheduler.Rule {
	return f.queue.rules[scheduler.QueueName("acme", "default", "nightly")]
}

// An update replaces the rule and what runs, on record and on the queue, and
// keeps the name, the time of creation and whether the schedule is enabled.
func TestUpdateReplacesTheRuleAndWhatRuns(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		f := newFixture()
		f.stored(enabled)
		rec, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often)
		if err != nil {
			t.Fatal(err)
		}
		want := domain.Schedule{
			Tenant: "acme", Namespace: "default", Name: "nightly", EverySeconds: 30, OverlapPolicy: OverlapQueue, Ref: often.Ref,
			Payload: often.Payload, Enabled: enabled, CreatedAtMS: 7, Kind: KindInterval, JitterMs: 500,
		}
		if !reflect.DeepEqual(rec, want) || !reflect.DeepEqual(f.store.records["nightly"], want) {
			t.Fatalf("updated %+v, stored %+v, want %+v", rec, f.store.records["nightly"], want)
		}
		if r := f.rule(); r.Rule != "@every 30s" || r.Timezone != "" || r.Paused == enabled {
			t.Fatalf("the rule on the queue = %+v", r)
		}
		if len(f.trail.changes) != 1 || f.trail.changes[0].Action != "schedule.update" || f.trail.changes[0].Resource != "schedule://acme/default/nightly" ||
			f.trail.changes[0].Detail["every_seconds"] != 30 || f.trail.changes[0].Detail["overlap_policy"] != OverlapQueue {
			t.Fatalf("audited %+v", f.trail.changes)
		}
	}
}

// A field the update leaves out takes its default, as on create: it is not
// kept from the schedule as it was.
func TestUpdateTakesTheDefaultsOfWhatItLeavesOut(t *testing.T) {
	f := newFixture()
	f.stored(true)
	rec, err := f.svc.Update(t.Context(), "acme", "default", "nightly", Request{Cron: "0 4 * * *", Ref: domain.Ref{Function: "report"}})
	if err != nil {
		t.Fatal(err)
	}
	want := domain.Schedule{
		Tenant: "acme", Namespace: "default", Name: "nightly", OverlapPolicy: OverlapSkip, Ref: domain.Ref{Function: "report"},
		Enabled: true, CreatedAtMS: 7, Kind: KindCron, Cron: "0 4 * * *",
	}
	if !reflect.DeepEqual(rec, want) {
		t.Fatalf("updated %+v, want %+v", rec, want)
	}
}

// An update of a schedule that does not exist creates nothing, on record or
// on the queue.
func TestUpdateCreatesNothing(t *testing.T) {
	f := newFixture()
	if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("Update = %v, want domain.ErrNotFound", err)
	}
	if len(f.store.records) != 0 || len(f.queue.calls) != 0 || len(f.trail.changes) != 0 {
		t.Fatalf("stored %v, asked the queue %v, audited %v", f.store.records, f.queue.calls, f.trail.changes)
	}
}

// An update refuses what a create refuses, and then changes nothing: a
// request that is not valid does not reach the queue, and a rule the queue
// refuses is not stored.
func TestUpdateRefusesWhatCreateRefuses(t *testing.T) {
	f := newFixture()
	before := f.stored(true)
	both := often
	both.Cron = "0 4 * * *"
	var csErr *cserrors.CSError
	if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", both); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationFailed {
		t.Fatalf("an interval with a cron rule = %v", err)
	}
	if _, err := f.svc.Update(t.Context(), "acme", "default", "a/b", often); !errors.As(err, &csErr) || csErr.Code != cserrors.CSValidationName {
		t.Fatalf("a name no schedule has = %v", err)
	}
	if len(f.queue.calls) != 0 {
		t.Fatalf("the queue was asked %v", f.queue.calls)
	}
	f.queue.refuse = cserrors.New(cserrors.CSValidationFailed, "day-of-week 7 is out of range")
	if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, f.queue.refuse) {
		t.Fatalf("Update = %v, want the queue's refusal", err)
	}
	if !reflect.DeepEqual(f.store.records["nightly"], before) || f.rule() != scheduler.RuleOf(before) || len(f.trail.changes) != 0 {
		t.Fatalf("stored %+v, the queue has %+v, audited %+v", f.store.records["nightly"], f.rule(), f.trail.changes)
	}
}

// The queue took the new rule and the storage failed to answer for the
// record: the update fails and leaves the rule where it is, since the record
// may have been stored all the same. When it was not, the reconciliation
// gives the queue the rule of the record back.
func TestUpdateThatCannotStoreLeavesItsRuleToTheReconciliation(t *testing.T) {
	f := newFixture()
	before := f.stored(true)
	f.store.writeErr = cserrors.New(cserrors.CSStorageWriteFailed, "down")
	if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, f.store.writeErr) {
		t.Fatalf("Update = %v, want the failure of the storage", err)
	}
	if got, want := f.queue.took(), []string{"put nightly"}; !slices.Equal(got, want) {
		t.Fatalf("the queue was asked %v, want %v", got, want)
	}
	if r := f.rule(); r.Rule != "@every 30s" || !reflect.DeepEqual(f.store.records["nightly"], before) || len(f.trail.changes) != 0 || len(f.log.said()) != 0 {
		t.Fatalf("the queue has %+v, the storage %+v, the audit %v, the log %v", r, f.store.records["nightly"], f.trail.changes, f.log.said())
	}
	if err := f.svc.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.rule() != scheduler.RuleOf(before) {
		t.Fatalf("after the reconciliation the queue has %+v, want the rule of the record, %+v", f.rule(), scheduler.RuleOf(before))
	}
}

// A write that failed for its caller may still happen. The update then left
// the schedule with its new rule: it must not have put the old one back
// meanwhile.
func TestUpdateWhoseRecordIsStoredAfterAllKeepsItsRule(t *testing.T) {
	f := newFixture()
	f.stored(true)
	f.store.writeErr, f.store.landsLate = cserrors.New(cserrors.CSStorageUnavailable, "no answer in time"), true
	if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, f.store.writeErr) {
		t.Fatalf("Update = %v, want the failure of the storage", err)
	}
	f.store.land()
	rec := f.store.records["nightly"]
	if rec.EverySeconds != 30 || f.rule() != scheduler.RuleOf(rec) {
		t.Fatalf("stored %+v; the queue has %+v, want the rule of the record", rec, f.rule())
	}
	f.queue.took()
	if err := f.svc.ReconcileOnce(t.Context()); err != nil || len(f.queue.took()) != 0 {
		t.Fatalf("the reconciliation found the queue out of line (%v)", err)
	}
}

// An update finds the schedule and, before it writes, is crossed by the
// delete of the schedule. The delete wins: the update answers not found,
// the record is not written back, and the rule the update gave the queue
// for a schedule that is gone does not stay behind.
func TestUpdateDoesNotUndoADeleteThatCrossesIt(t *testing.T) {
	f := newFixture()
	f.stored(true)
	f.store.afterRead = func() {
		if err := f.svc.Delete(t.Context(), "acme", "default", "nightly"); err != nil {
			t.Errorf("the delete that crosses: %v", err)
		}
	}
	if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("the update crossed by a delete = %v, want domain.ErrNotFound", err)
	}
	name := scheduler.QueueName("acme", "default", "nightly")
	if got, want := f.queue.calls, []string{"delete " + name, "put nightly", "delete " + name}; !slices.Equal(got, want) {
		t.Fatalf("the queue was asked %v, want %v", got, want)
	}
	if len(f.store.records) != 0 || len(f.queue.rules) != 0 {
		t.Fatalf("after the delete the storage holds %v and the queue %v", f.store.records, f.queue.rules)
	}
	if len(f.trail.changes) != 1 || f.trail.changes[0].Action != "schedule.delete" {
		t.Fatalf("audited %+v", f.trail.changes)
	}
}

// The caller of an update goes away once the storage refused the record of
// a schedule that was deleted meanwhile. The rule the update gave the queue
// goes all the same: putting the queue back in line does not end with the
// request.
func TestUpdateRemovesItsRuleAlsoWhenItsCallerWentAway(t *testing.T) {
	f := newFixture()
	f.stored(true)
	ctx, gone := context.WithCancel(t.Context())
	defer gone()
	f.store.afterRead = func() {
		if err := f.svc.Delete(t.Context(), "acme", "default", "nightly"); err != nil {
			t.Errorf("the delete that crosses: %v", err)
		}
		// The update reads the schedule again after its write was refused:
		// its caller is gone from then on.
		f.store.afterRead = gone
	}
	if _, err := f.svc.Update(ctx, "acme", "default", "nightly", often); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("the update crossed by a delete = %v, want domain.ErrNotFound", err)
	}
	if ctx.Err() == nil {
		t.Fatal("the caller did not go away")
	}
	if len(f.queue.rules) != 0 || len(f.log.said()) != 0 {
		t.Fatalf("the queue holds %v for a schedule that is gone; logged %v", f.queue.rules, f.log.said())
	}
}

// When the queue cannot be told that the schedule is gone, the rule of the
// update stays until the reconciliation removes it, as it does after a
// delete that could not tell the queue.
func TestTheReconciliationRemovesTheRuleOfAnUpdateThatADeleteCrossed(t *testing.T) {
	f := newFixture()
	f.stored(true)
	refusing := &refusesAfterTheFirstPut{queue: f.queue, err: cserrors.New(cserrors.CSCodeQUnavailable, "down")}
	svc := New(f.store, refusing, f.trail, f.log, nil)
	f.store.afterRead = func() {
		if err := svc.Delete(t.Context(), "acme", "default", "nightly"); err != nil {
			t.Errorf("the delete that crosses: %v", err)
		}
	}
	if _, err := svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("the update crossed by a delete = %v, want domain.ErrNotFound", err)
	}
	if r := f.rule(); r.Rule != "@every 30s" {
		t.Fatalf("the rule on the queue = %+v, want the one the update left", r)
	}
	if said := f.log.said(); len(said) != 1 || !strings.HasPrefix(said[0], "warn the queue does not follow the record of a schedule yet") {
		t.Fatalf("logged %v", said)
	}
	refusing.err = nil
	if err := svc.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.queue.rules) != 0 {
		t.Fatalf("after the reconciliation the queue holds %v", f.queue.rules)
	}
}

// An update that another request crosses, between its read and its write,
// is made again on the schedule as that request left it, and gives the
// queue its rule again: record and queue end with what the update asked.
func TestUpdateIsMadeOnWhatAnotherRequestStoredMeanwhile(t *testing.T) {
	f := newFixture()
	f.stored(true)
	f.store.afterRead = func() {
		other := f.store.records["nightly"]
		other.Cron, other.Enabled = "0 5 * * *", false
		f.store.records["nightly"] = other
		f.queue.rules[scheduler.RuleOf(other).Name] = scheduler.RuleOf(other)
	}
	rec, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often)
	if err != nil {
		t.Fatal(err)
	}
	if rec.EverySeconds != 30 || rec.Enabled || rec.CreatedAtMS != 7 || !reflect.DeepEqual(f.store.records["nightly"], rec) {
		t.Fatalf("updated %+v, stored %+v; want the update on the schedule the other request disabled", rec, f.store.records["nightly"])
	}
	if f.rule() != scheduler.RuleOf(rec) || !f.rule().Paused {
		t.Fatalf("the rule on the queue = %+v, want the one of the record, %+v", f.rule(), scheduler.RuleOf(rec))
	}
	if got, want := f.queue.took(), []string{"put nightly", "put nightly"}; !slices.Equal(got, want) || len(f.trail.changes) != 1 {
		t.Fatalf("the queue was asked %v, want %v; audited %+v", got, want, f.trail.changes)
	}
}

// An update whose record the storage refused, because another request wrote
// the schedule meanwhile, starts again, and its second attempt fails. The
// queue has the rule of the first attempt, which is known not to be stored:
// the update gives the queue the rule of the record back, unless its second
// attempt failed at the write of a record that may have been stored.
func TestUpdateThatFailsAfterItsRecordWasRefused(t *testing.T) {
	failure := errors.New("down")
	for name, tc := range map[string]struct {
		// fail makes the second attempt fail. It runs after the first read
		// of the update.
		fail func(f *fixture)
		// inLine is whether the queue ends with the rule of the record.
		inLine bool
	}{
		"the schedule cannot be read again": {
			fail:   func(f *fixture) { f.store.readErr = failure },
			inLine: true,
		},
		"the queue does not take the rule again": {
			fail: func(f *fixture) {
				f.store.afterRead = func() {
					f.queue.refuse = failure
					// The queue is back when the update puts it in line.
					f.store.afterRead = func() { f.queue.refuse = nil }
				}
			},
			inLine: true,
		},
		"the storage fails to answer for the record": {
			fail:   func(f *fixture) { f.store.afterRead = func() { f.store.writeErr = failure } },
			inLine: false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture()
			f.stored(true)
			f.store.afterRead = func() {
				other := f.store.records["nightly"]
				other.Cron = "0 5 * * *"
				f.store.records["nightly"] = other
				f.queue.rules[scheduler.RuleOf(other).Name] = scheduler.RuleOf(other)
				tc.fail(f)
			}
			if _, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often); !errors.Is(err, failure) {
				t.Fatalf("Update = %v, want the failure of its second attempt", err)
			}
			stored := f.store.records["nightly"]
			if stored.Cron != "0 5 * * *" || len(f.trail.changes) != 0 {
				t.Fatalf("stored %+v, audited %+v; want what the other request stored and nothing audited", stored, f.trail.changes)
			}
			if inLine := f.rule() == scheduler.RuleOf(stored); inLine != tc.inLine {
				t.Fatalf("the queue has %+v and the record makes %+v: in line = %v, want %v", f.rule(), scheduler.RuleOf(stored), inLine, tc.inLine)
			}
			if !tc.inLine && f.rule().Rule != "@every 30s" {
				t.Fatalf("the queue has %+v, want the rule the update left", f.rule())
			}
		})
	}
}

// A schedule that another request writes every time the update read it ends
// the update with an error. Nothing of the update is stored, and the queue
// is left with the rule of the record.
func TestUpdateGivesUpOnAScheduleThatKeepsChanging(t *testing.T) {
	f := newFixture()
	f.stored(true)
	var cross func()
	cross = func() {
		other := f.store.records["nightly"]
		other.JitterMs++
		f.store.records["nightly"] = other
		if other.JitterMs < updateAttempts {
			f.store.afterRead = cross
		}
	}
	f.store.afterRead = cross
	_, err := f.svc.Update(t.Context(), "acme", "default", "nightly", often)
	var csErr *cserrors.CSError
	if !errors.As(err, &csErr) || csErr.Code != cserrors.CSStorageCASFailed {
		t.Fatalf("Update = %v, want %s", err, cserrors.CSStorageCASFailed)
	}
	stored := f.store.records["nightly"]
	if stored.Cron != "0 3 * * *" || stored.JitterMs != updateAttempts || f.rule() != scheduler.RuleOf(stored) || len(f.trail.changes) != 0 {
		t.Fatalf("stored %+v, the queue has %+v, audited %+v", stored, f.rule(), f.trail.changes)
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

// The queue holds the rule of a schedule as an older version put it: the
// same rule, in the same time zone, with deliveries that Sous no longer asks
// for. The reconciliation puts the rule again, by the record, and once: the
// rule the queue then holds is in line.
func TestReconcileOncePutsAgainARuleTheQueueHoldsOutdated(t *testing.T) {
	f := newFixture()
	ctx := t.Context()
	for _, name := range []string{"old", "current"} {
		rec := domain.Schedule{Tenant: "acme", Namespace: "default", Name: name, EverySeconds: 60, Enabled: true}
		f.store.records[name] = rec
		f.queue.rules[scheduler.RuleOf(rec).Name] = scheduler.RuleOf(rec)
	}
	old := scheduler.QueueName("acme", "default", "old")
	outdated := f.queue.rules[old]
	outdated.Outdated = true
	f.queue.rules[old] = outdated
	// A rule that is not Sous's is not Sous's to bring up to date.
	f.queue.rules["others"] = scheduler.Rule{Name: "others", Rule: "@daily", Outdated: true}

	if err := f.svc.ReconcileOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := f.queue.took(), []string{"put old"}; !slices.Equal(got, want) {
		t.Fatalf("the queue was asked %v, want %v", got, want)
	}
	if f.queue.rules[old].Outdated {
		t.Fatal("the rule is still outdated after it was put again")
	}
	if err := f.svc.ReconcileOnce(ctx); err != nil || len(f.queue.took()) != 0 {
		t.Fatalf("a second reconciliation asked the queue again: %v", err)
	}
	if !f.queue.rules["others"].Outdated {
		t.Fatal("a rule that is not Sous's was put again")
	}
}

// A request changes a schedule while the reconciliation is at work. The
// reconciliation acts on the schedule as it is by then: it does not give the
// queue the rule of the schedule as it was back, and it puts no rule for a
// schedule that is gone.
func TestReconcileOnceDoesNotUndoAChangeThatCrossesIt(t *testing.T) {
	name := scheduler.QueueName("acme", "default", "nightly")
	later := func(f *fixture) domain.Schedule {
		rec := f.store.records["nightly"]
		rec.Cron = "0 5 * * *"
		return rec
	}
	t.Run("a create between the two lists", func(t *testing.T) {
		f := newFixture()
		lists := 0
		between := func() {
			if lists++; lists == 2 {
				f.stored(true)
			}
		}
		f.queue.onRules, f.store.onList = between, between
		if err := f.svc.ReconcileOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if rec, stored := f.store.records["nightly"]; !stored || f.rule() != scheduler.RuleOf(rec) {
			t.Fatalf("the schedule is stored = %v; the queue has %+v, want the rule of the record", stored, f.queue.rules)
		}
	})
	t.Run("an update as the queue is listed", func(t *testing.T) {
		f := newFixture()
		f.stored(true)
		f.queue.onRules = func() {
			rec := later(f)
			f.store.records["nightly"], f.queue.rules[name] = rec, scheduler.RuleOf(rec)
		}
		if err := f.svc.ReconcileOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if rec := f.store.records["nightly"]; f.rule() != scheduler.RuleOf(rec) {
			t.Fatalf("the queue has %+v, want the rule of the record, %+v", f.rule(), scheduler.RuleOf(rec))
		}
	})
	t.Run("an update whose record is stored after the records were listed", func(t *testing.T) {
		f := newFixture()
		f.stored(true)
		rec := later(f)
		// The queue has the rule of the update already.
		f.queue.rules[name] = scheduler.RuleOf(rec)
		f.store.afterList = func() { f.store.records["nightly"] = rec }
		if err := f.svc.ReconcileOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if calls := f.queue.took(); f.rule() != scheduler.RuleOf(rec) || len(calls) != 0 {
			t.Fatalf("the queue was asked %v and has %+v, want the rule of the record, %+v, left alone", calls, f.rule(), scheduler.RuleOf(rec))
		}
	})
	t.Run("an update, after the records were listed, of a schedule whose rule was off", func(t *testing.T) {
		f := newFixture()
		f.stored(true)
		f.queue.rules[name] = scheduler.Rule{Name: name, Rule: "0 9 * * *", Timezone: "UTC"}
		rec := later(f)
		f.store.afterList = func() {
			f.store.records["nightly"], f.queue.rules[name] = rec, scheduler.RuleOf(rec)
		}
		if err := f.svc.ReconcileOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if f.rule() != scheduler.RuleOf(rec) {
			t.Fatalf("the queue has %+v, want the rule of the record, %+v", f.rule(), scheduler.RuleOf(rec))
		}
	})
	t.Run("a schedule that cannot be read again", func(t *testing.T) {
		f := newFixture()
		rec := f.stored(true)
		off := scheduler.Rule{Name: name, Rule: "0 9 * * *", Timezone: "UTC"}
		f.queue.rules[name] = off
		down := errors.New("storage down")
		f.store.afterList = func() { f.store.readErr = down }
		if err := f.svc.ReconcileOnce(t.Context()); !errors.Is(err, down) {
			t.Fatalf("ReconcileOnce = %v, want the failure of the read", err)
		}
		// Nothing is known of the schedule: its rule waits for the next round.
		if calls := f.queue.took(); len(calls) != 0 || f.rule() != off {
			t.Fatalf("the queue was asked %v and has %+v, want the rule left as it was", calls, f.rule())
		}
		if err := f.svc.ReconcileOnce(t.Context()); err != nil || f.rule() != scheduler.RuleOf(rec) {
			t.Fatalf("the next round = %v, and the queue has %+v, want the rule of the record", err, f.rule())
		}
	})
	t.Run("a delete after the records were listed", func(t *testing.T) {
		f := newFixture()
		f.stored(true)
		// The queue is off, and could not be told of the delete.
		f.queue.rules[name] = scheduler.Rule{Name: name, Rule: "0 9 * * *", Timezone: "UTC"}
		f.store.afterList = func() { delete(f.store.records, "nightly") }
		if err := f.svc.ReconcileOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got, want := f.queue.took(), []string{"delete " + name}; !slices.Equal(got, want) || len(f.queue.rules) != 0 {
			t.Fatalf("the queue was asked %v, want %v, and holds %v", got, want, f.queue.rules)
		}
	})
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
