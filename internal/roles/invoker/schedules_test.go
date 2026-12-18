package invoker

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/scheduler"
)

// schedule stores a schedule for a function and returns the tick the queue
// would produce for it.
func (b *bench) schedule(name, function string, change func(*api.ScheduleRecord)) func(id string, delivery int) messaging.Delivery {
	b.t.Helper()
	rec := api.ScheduleRecord{
		Tenant: testTenant, Namespace: "default", Name: name, EverySeconds: 60, OverlapPolicy: "skip",
		Ref: api.ScheduleRef{Function: function, Alias: "prod"}, Payload: map[string]any{"from": name}, Enabled: true,
	}
	if change != nil {
		change(&rec)
	}
	if err := b.store.PutSchedule(context.Background(), rec); err != nil {
		b.t.Fatal(err)
	}
	body, _ := json.Marshal(scheduler.Tick{Tenant: rec.Tenant, Namespace: rec.Namespace, Name: rec.Name})
	return func(id string, delivery int) messaging.Delivery {
		return messaging.Delivery{Envelope: messaging.Envelope{ID: id, Tenant: rec.Tenant, Body: body}, Number: delivery}
	}
}

func (b *bench) tick(d messaging.Delivery) messaging.Outcome {
	b.t.Helper()
	outcome, err := b.exec.handleScheduleTick(context.Background(), d)
	if err != nil {
		b.t.Fatalf("tick %s: %v", d.ID, err)
	}
	return outcome
}

func skippedBecause(outcome messaging.Outcome) string {
	why, _ := outcome.Result.(map[string]any)["skipped"].(string)
	return why
}

// A tick runs the schedule's function, with the schedule's payload, as the
// scheduler's principal, and the outcome of the function answers the tick.
func TestATickRunsTheFunctionOfItsSchedule(t *testing.T) {
	b := newBench(t, nil)
	b.publish("job", `export default async function(event, ctx){
  cs.kv.set("ctr:seen", { from: event.from, trigger: ctx.trigger.type, schedule: ctx.trigger.source.schedule_name, sub: ctx.principal.sub });
  return { statusCode: 200, body: "ticked" };
}`, 1, 1000)
	tick := b.schedule("nightly", "job", nil)
	outcome := b.tick(tick("tick-1", 1))
	result, ok := outcome.Result.(api.InvocationResult)
	if !ok || outcome.Failed || result.Status != "success" || result.Result.Body != "ticked" {
		t.Fatalf("the answer of the tick = %+v", outcome)
	}
	seen, err := b.store.KVGet(t.Context(), testTenant, "ctr:seen")
	if err != nil || seen != `{"from":"nightly","schedule":"nightly","sub":"sp:cs-scheduler","trigger":"schedule"}` {
		t.Fatalf("the function saw %s (%v)", seen, err)
	}
	rec, err := b.store.GetActivation(t.Context(), testTenant, result.ActivationID)
	if err != nil || rec.Trigger.Type != "schedule" || rec.Trigger.Source["tick_id"] != "tick-1" {
		t.Fatalf("the activation of the tick = %+v, %v", rec, err)
	}

	// The same tick delivered again is the same invocation; another tick is
	// another one.
	again := b.tick(tick("tick-1", 2))
	if repeated := again.Result.(api.InvocationResult); repeated.ActivationID != result.ActivationID {
		t.Fatalf("a second delivery of the tick ran as %s, not %s", repeated.ActivationID, result.ActivationID)
	}
	next := b.tick(tick("tick-2", 1))
	if other := next.Result.(api.InvocationResult); other.ActivationID == result.ActivationID {
		t.Fatal("two ticks share an activation")
	}
}

// Ticks that will not run are answered with the reason, not failed.
func TestTicksThatDoNotRun(t *testing.T) {
	b := newBench(t, nil)
	b.publish("job", counting("ctr:job", 0), 1, 1000)
	var removed []string
	b.broker.DeleteScheduleFn = func(_ context.Context, name string) error {
		removed = append(removed, name)
		return nil
	}

	// A schedule that was deleted: the queue is told to stop its ticks.
	gone := b.schedule("gone", "job", nil)
	if err := b.store.DeleteSchedule(t.Context(), testTenant, "default", "gone"); err != nil {
		t.Fatal(err)
	}
	if outcome := b.tick(gone("t1", 1)); outcome.Failed || skippedBecause(outcome) != "deleted" {
		t.Fatalf("tick of a deleted schedule = %+v", outcome)
	}
	if len(removed) != 1 || removed[0] != scheduler.QueueName(testTenant, "default", "gone") {
		t.Fatalf("schedules removed from the queue: %v", removed)
	}

	disabled := b.schedule("off", "job", func(r *api.ScheduleRecord) { r.Enabled = false })
	if outcome := b.tick(disabled("t1", 1)); outcome.Failed || skippedBecause(outcome) != "disabled" {
		t.Fatalf("tick of a disabled schedule = %+v", outcome)
	}

	// A version that lets no schedule invoke it.
	b.publish("private", counting("ctr:private", 0), 1, 1000)
	version, err := b.store.GetVersion(t.Context(), testTenant, "default", "private", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(version.Config.Authz.InvokeScheduleRoles) == 0 {
		t.Fatal("the test version allows no schedule role to begin with")
	}
	b.exec.store = denySchedules{b.store}
	closed := b.schedule("closed", "private", nil)
	if outcome := b.tick(closed("t1", 1)); outcome.Failed || skippedBecause(outcome) == "" || b.runs("ctr:private") != 0 {
		t.Fatalf("tick for a version closed to schedules = %+v", outcome)
	}
	b.exec.store = b.store

	// A schedule whose function is gone fails its tick for good, instead of
	// coming back for ever.
	orphan := b.schedule("orphan", "missing", nil)
	if outcome := b.tick(orphan("t1", 1)); !outcome.Failed || outcome.Reason == "" {
		t.Fatalf("tick for a function that does not exist = %+v", outcome)
	}
	for name, body := range map[string]string{"no JSON": "{", "no schedule": `{"tenant":"acme-dev"}`} {
		outcome, err := b.exec.handleScheduleTick(t.Context(), messaging.Delivery{Envelope: messaging.Envelope{ID: "x", Body: json.RawMessage(body)}, Number: 1})
		if err != nil || !outcome.Failed {
			t.Errorf("tick with %s = %+v, %v", name, outcome, err)
		}
	}
	if n := b.runs("ctr:job"); n != 0 {
		t.Fatalf("the function ran %d times", n)
	}
}

// denySchedules serves versions that allow no schedule to invoke them.
type denySchedules struct{ *countingStore }

func (d denySchedules) GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (api.VersionRecord, error) {
	rec, err := d.countingStore.GetVersion(ctx, tenant, namespace, function, version)
	rec.Config.Authz.InvokeScheduleRoles = []string{"somebody-else"}
	return rec, err
}

// With the policy "skip", a tick that comes while the previous one runs does
// not run. Once that one is done, the next tick runs.
func TestATickIsSkippedWhileThePreviousOneRuns(t *testing.T) {
	b := newBench(t, nil)
	b.publish("slow", busy(250), 4, 2000)
	tick := b.schedule("often", "slow", nil)

	var wg sync.WaitGroup
	first := make(chan messaging.Outcome, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		first <- b.tick(tick("t1", 1))
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(b.exec.inflight) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if outcome := b.tick(tick("t2", 1)); outcome.Failed || skippedBecause(outcome) == "" {
		t.Fatalf("a tick during the previous one = %+v", outcome)
	}
	wg.Wait()
	if outcome := <-first; outcome.Failed || outcome.Result.(api.InvocationResult).Status != "success" {
		t.Fatalf("the first tick = %+v", outcome)
	}
	if outcome := b.tick(tick("t3", 1)); outcome.Failed || outcome.Result.(api.InvocationResult).Status != "success" {
		t.Fatalf("a tick after the previous one finished = %+v", outcome)
	}

	// Other policies let ticks overlap.
	parallel := b.schedule("parallel", "slow", func(r *api.ScheduleRecord) { r.OverlapPolicy = "parallel" })
	results := make(chan messaging.Outcome, 2)
	for _, id := range []string{"p1", "p2"} {
		go func() { results <- b.tick(parallel(id, 1)) }()
	}
	for range 2 {
		if outcome := <-results; outcome.Failed || outcome.Result.(api.InvocationResult).Status != "success" {
			t.Fatalf("an overlapping tick under the policy parallel = %+v", outcome)
		}
	}
}

// A schedule with jitter runs its tick later: the queue holds the tick for a
// wait of a second or more, and only once.
func TestJitterDelaysATickOnTheQueue(t *testing.T) {
	b := newBench(t, nil)
	b.publish("job", counting("ctr:job", 0), 1, 1000)
	var rec api.ScheduleRecord
	tick := b.schedule("spread", "job", func(r *api.ScheduleRecord) { r.JitterMs = 3_600_000; rec = *r })
	wait := scheduler.Jitter(rec)
	if wait < time.Second || wait >= time.Hour {
		t.Fatalf("the jitter of the test schedule is %v", wait)
	}
	if outcome := b.tick(tick("t1", 1)); outcome.RetryAfter != wait || b.runs("ctr:job") != 0 {
		t.Fatalf("first delivery = %+v after %d runs, want the tick back in %v", outcome, b.runs("ctr:job"), wait)
	}
	if outcome := b.tick(tick("t1", 2)); outcome.RetryAfter != 0 || outcome.Failed || b.runs("ctr:job") != 1 {
		t.Fatalf("second delivery = %+v after %d runs", outcome, b.runs("ctr:job"))
	}
}

// A tick is retried like other work that nobody waits for, and the mark of
// the running tick does not outlive an attempt.
func TestAFailedTickIsRetried(t *testing.T) {
	b := newBench(t, func(cfg *config.Config) { cfg.CSInvokerPool.Retry.MaxAttempts = 2 })
	b.publish("flaky", counting("ctr:flaky", 1), 1, 1000)
	tick := b.schedule("retried", "flaky", nil)
	if outcome := b.tick(tick("t1", 1)); outcome.RetryAfter <= 0 {
		t.Fatalf("a failed tick = %+v", outcome)
	}
	if outcome := b.tick(tick("t1", 2)); outcome.Failed || outcome.Result.(api.InvocationResult).Result.Body != "run 2" {
		t.Fatalf("the tick's second attempt = %+v", outcome)
	}
}

func TestStorageFailureReturnsTheTick(t *testing.T) {
	b := newBench(t, nil)
	b.publish("job", counting("ctr:job", 0), 1, 1000)
	tick := b.schedule("nightly", "job", nil)
	b.store.failWrites.Store(true)
	if _, err := b.exec.handleScheduleTick(t.Context(), tick("t1", 1)); codeOf(err) != cserrors.CSStorageUnavailable {
		t.Fatalf("tick with storage down = %v", err)
	}
}
