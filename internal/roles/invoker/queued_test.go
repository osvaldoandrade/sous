package invoker

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

func threeAttempts(cfg *config.Config) { cfg.CSInvokerPool.Retry.MaxAttempts = 3 }

// deliver hands the message to the executor as its nth delivery.
func (b *bench) deliver(req domain.InvocationRequest, n int) messaging.Outcome {
	b.t.Helper()
	outcome, err := b.exec.handleQueued(context.Background(), messaging.Delivery{Number: n}, req)
	if err != nil {
		b.t.Fatalf("delivery %d: %v", n, err)
	}
	return outcome
}

// A function that fails once, with three attempts allowed, runs twice and
// ends in success. The wait between the attempts is the queue's: the failed
// attempt returns the message, and its next delivery runs the function again.
func TestAFailedAttemptReturnsToTheQueueAndTheNextDeliveryRunsAgain(t *testing.T) {
	b := newBench(t, threeAttempts)
	b.publish("flaky", counting("ctr:flaky", 1), 1, 1000)
	req := queued("flaky")

	first := b.deliver(req, 1)
	// base_ms 2000 with up to 20% jitter either way.
	if first.Failed || first.Result != nil || first.RetryAfter < 1600*time.Millisecond || first.RetryAfter > 2400*time.Millisecond {
		t.Fatalf("after the failed attempt: %+v, want the message back in about 2 s", first)
	}
	second := b.deliver(req, 2)
	result, ok := second.Result.(domain.InvocationResult)
	if !ok || second.Failed || second.RetryAfter != 0 || result.Status != "success" || result.Result.Body != "run 2" {
		t.Fatalf("after the second attempt: %+v", second)
	}
	if n := b.runs("ctr:flaky"); n != 2 {
		t.Fatalf("the function ran %d times, want 2", n)
	}

	// Each attempt is an activation of its own: the first under the ID the
	// caller was given, the second listed under it.
	failed, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || failed.Status != "error" || failed.Trigger.Source["attempt"] != float64(1) {
		t.Fatalf("the record of the first attempt = %+v, %v", failed, err)
	}
	children, err := b.store.GetActivationChildren(t.Context(), testTenant, req.ActivationID)
	if err != nil || len(children) != 1 || children[0] != result.ActivationID || result.ActivationID == req.ActivationID {
		t.Fatalf("attempts listed under the first: %v (%v), the second is %s", children, err, result.ActivationID)
	}
	succeeded, err := b.store.GetActivation(t.Context(), testTenant, result.ActivationID)
	if err != nil || succeeded.Status != "success" || succeeded.Trigger.Source["attempt"] != float64(2) || succeeded.Trigger.Source["retry_of"] != req.ActivationID {
		t.Fatalf("the record of the second attempt = %+v, %v", succeeded, err)
	}
	if stats := b.exec.retryMetrics.snapshot(); stats.Retry != 1 || stats.RetrySuccess != 1 || stats.DLQ != 0 {
		t.Fatalf("counters = %+v", stats)
	}
	if len(b.dead) != 0 {
		t.Fatalf("dead letters of work that succeeded: %v", b.dead)
	}

	// The message comes once more, as it does when the process dies before
	// the queue learned the answer. Nothing runs; the answer is the same.
	again := b.deliver(req, 3)
	if repeated, ok := again.Result.(domain.InvocationResult); !ok || again.Failed || repeated.Result.Body != "run 2" || b.runs("ctr:flaky") != 2 {
		t.Fatalf("a third delivery after the success: %+v, %d runs", again, b.runs("ctr:flaky"))
	}
}

// Work that fails every time runs as often as the policy allows, then fails
// for good: the last failure answers the message and a dead letter tells the
// whole story.
func TestWorkThatAlwaysFailsEndsDeadLettered(t *testing.T) {
	b := newBench(t, threeAttempts)
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	req := queued("broken")

	for n := 1; n <= 2; n++ {
		if outcome := b.deliver(req, n); outcome.Failed || outcome.RetryAfter <= 0 {
			t.Fatalf("delivery %d: %+v, want the message back", n, outcome)
		}
	}
	last := b.deliver(req, 3)
	result, ok := last.Result.(domain.InvocationResult)
	if !ok || !last.Failed || last.RetryAfter != 0 || result.Status != "error" || last.Reason == "" {
		t.Fatalf("the last attempt: %+v", last)
	}
	if n := b.runs("ctr:broken"); n != 3 {
		t.Fatalf("the function ran %d times, want 3", n)
	}
	letter, ok := b.dead["dlq_"+req.RequestID]
	if !ok || len(b.dead) != 1 {
		t.Fatalf("dead letters: %v", b.dead)
	}
	if letter.Schema != domain.DLQSchemaV1 || letter.AttemptCount != 3 || len(letter.Attempts) != 3 || letter.LastErrorCode != "Exception" ||
		letter.OriginalPayload.ActivationID != req.ActivationID || letter.Attempts[2].Attempt != 3 || letter.Attempts[0].ErrorMessage == "" {
		t.Fatalf("the dead letter = %+v", letter)
	}
	// It says where each attempt is on record and when it began.
	began := time.Now().Add(-time.Minute).UnixMilli()
	if letter.Attempts[0].ActivationID != req.ActivationID || letter.Attempts[1].ActivationID == req.ActivationID || letter.Attempts[1].ActivationID == letter.Attempts[2].ActivationID {
		t.Fatalf("the activations of the attempts = %+v", letter.Attempts)
	}
	for _, attempt := range letter.Attempts {
		if rec, err := b.store.GetActivation(t.Context(), testTenant, attempt.ActivationID); err != nil || rec.StartMS != attempt.StartedAtMS || attempt.StartedAtMS < began {
			t.Fatalf("attempt %d began at %d; its record says %d (%v)", attempt.Attempt, attempt.StartedAtMS, rec.StartMS, err)
		}
	}
	if letter.FirstSeenAtMS != letter.Attempts[0].StartedAtMS || letter.LastSeenAtMS < letter.Attempts[2].StartedAtMS {
		t.Fatalf("the dead letter spans %d to %d", letter.FirstSeenAtMS, letter.LastSeenAtMS)
	}
	if stats := b.exec.retryMetrics.snapshot(); stats.Retry != 2 || stats.RetrySuccess != 0 || stats.DLQ != 1 {
		t.Fatalf("counters = %+v", stats)
	}
}

// The wait before a retry grows with the attempts: base_ms doubles.
func TestTheWaitGrowsWithTheAttempts(t *testing.T) {
	b := newBench(t, func(cfg *config.Config) {
		cfg.CSInvokerPool.Retry.MaxAttempts = 4
		cfg.CSInvokerPool.Retry.JitterPct = 0
	})
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	req := queued("broken")
	for n, want := range []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second} {
		if outcome := b.deliver(req, n+1); outcome.RetryAfter != want {
			t.Fatalf("after attempt %d the message waits %v, want %v", n+1, outcome.RetryAfter, want)
		}
	}
}

// The delivery after the final failure repeats the answer without running.
func TestADeliveryAfterTheLastAttemptRunsNothing(t *testing.T) {
	b := newBench(t, func(cfg *config.Config) { cfg.CSInvokerPool.Retry.MaxAttempts = 2 })
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	req := queued("broken")
	b.deliver(req, 1)
	final := b.deliver(req, 2)
	again := b.deliver(req, 3)
	if !final.Failed || !again.Failed || again.Reason != final.Reason || b.runs("ctr:broken") != 2 || len(b.dead) != 1 {
		t.Fatalf("final %+v, again %+v, %d runs, %d dead letters", final, again, b.runs("ctr:broken"), len(b.dead))
	}
	if stats := b.exec.retryMetrics.snapshot(); stats.Retry != 1 || stats.RetrySuccess != 0 {
		t.Fatalf("counters = %+v", stats)
	}
}

// With one attempt, the default, a failure is final at once.
func TestWithoutRetriesAFailureIsFinal(t *testing.T) {
	b := newBench(t, nil)
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	outcome := b.deliver(queued("broken"), 1)
	if !outcome.Failed || outcome.RetryAfter != 0 || b.runs("ctr:broken") != 1 || len(b.dead) != 1 {
		t.Fatalf("outcome %+v, %d runs, %d dead letters", outcome, b.runs("ctr:broken"), len(b.dead))
	}
}

// Only the failures the policy lists are repeated.
func TestAFailureThePolicyDoesNotListIsFinal(t *testing.T) {
	b := newBench(t, func(cfg *config.Config) {
		cfg.CSInvokerPool.Retry.MaxAttempts = 3
		cfg.CSInvokerPool.Retry.RetryableErrors = []string{"CS_RUNTIME_TIMEOUT"}
	})
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	if outcome := b.deliver(queued("broken"), 1); !outcome.Failed || b.runs("ctr:broken") != 1 {
		t.Fatalf("an exception under a policy that repeats timeouts: %+v, %d runs", outcome, b.runs("ctr:broken"))
	}
	// A timeout is on the list.
	b.publish("slow", busy(400), 1, 50)
	if outcome := b.deliver(queued("slow"), 1); outcome.Failed || outcome.RetryAfter <= 0 {
		t.Fatalf("a timeout under the same policy: %+v", outcome)
	}
}

// Storage that does not answer is not a failure of the function: the message
// goes back as it came, and no attempt is counted.
func TestStorageFailureIsNotAnAttempt(t *testing.T) {
	b := newBench(t, threeAttempts)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	req := queued("hello")
	b.store.failWrites.Store(true)
	if _, err := b.exec.handleQueued(t.Context(), messaging.Delivery{Number: 1}, req); codeOf(err) != cserrors.CSStorageUnavailable {
		t.Fatalf("delivery with storage down = %v", err)
	}
	b.store.failWrites.Store(false)
	outcome := b.deliver(req, 2)
	if result, ok := outcome.Result.(domain.InvocationResult); !ok || result.Status != "success" || result.ActivationID != req.ActivationID {
		t.Fatalf("delivery once storage is back: %+v", outcome)
	}
}

// Earlier versions queued invocations whose caller waited. One that is still
// on the queue has nobody to answer, and is not run.
func TestWorkQueuedForACallerThatWaitedIsNotRun(t *testing.T) {
	b := newBench(t, nil)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	outcome := b.deliver(waiting("hello", time.Second), 1)
	if !outcome.Failed || b.runs("ctr:hello") != 0 || b.store.starts.Load()+b.store.records.Load() != 0 {
		t.Fatalf("outcome %+v, %d runs", outcome, b.runs("ctr:hello"))
	}
}

// With retries, sampling does not drop the record of an attempt: the
// attempts are counted by their records.
func TestAttemptsAreRecordedWhateverTheSampling(t *testing.T) {
	b := newBench(t, threeAttempts)
	b.publish("flaky", counting("ctr:flaky", 1), 1, 1000)
	req := queued("flaky")
	req.Trigger.Sampling = &domain.SamplingPolicy{Mode: "probabilistic", Probability: 0}
	b.deliver(req, 1)
	outcome := b.deliver(req, 2)
	if outcome.Failed || outcome.RetryAfter != 0 || b.runs("ctr:flaky") != 2 {
		t.Fatalf("second delivery: %+v after %d runs", outcome, b.runs("ctr:flaky"))
	}
	// The second delivery ran the second attempt, because the first was on
	// record.
	first, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || first.Status != "error" || outcome.Result.(domain.InvocationResult).ActivationID == req.ActivationID {
		t.Fatalf("the first attempt's record = %+v, %v; the second ran as %s", first, err, outcome.Result.(domain.InvocationResult).ActivationID)
	}
}

func TestAttemptOf(t *testing.T) {
	req := domain.InvocationRequest{ActivationID: "a1", RequestID: "r1", Trigger: domain.Trigger{Type: "api", Source: map[string]any{"mode": "async"}}}
	first, second, third := attemptOf(req, 1), attemptOf(req, 2), attemptOf(req, 3)
	if first.ActivationID != "a1" || first.Trigger.Source["attempt"] != 1 || first.Trigger.Source["retry_of"] != nil {
		t.Fatalf("first attempt = %+v", first)
	}
	if _, err := uuid.Parse(second.ActivationID); err != nil || second.ActivationID == third.ActivationID || second.ActivationID != attemptOf(req, 2).ActivationID {
		t.Fatalf("later attempts are %q and %q", second.ActivationID, third.ActivationID)
	}
	if second.RequestID != "r1" || second.Trigger.Source["retry_of"] != "a1" || second.Trigger.Source["mode"] != "async" {
		t.Fatalf("second attempt = %+v", second)
	}
	if _, touched := req.Trigger.Source["attempt"]; touched {
		t.Fatal("the invocation itself was changed")
	}
	other := attemptOf(domain.InvocationRequest{ActivationID: "a2"}, 2)
	if other.ActivationID == second.ActivationID {
		t.Fatal("attempts of different invocations share an activation")
	}
}

func TestRetryPolicyOfAnInvocation(t *testing.T) {
	fallback := domain.RetryPolicy{MaxAttempts: 2, BaseMs: 100}.Resolved()
	carried := func(v any) domain.InvocationRequest {
		return domain.InvocationRequest{Trigger: domain.Trigger{Source: map[string]any{"retry_policy": v}}}
	}
	if got := triggerRetryPolicy(domain.InvocationRequest{}, fallback); got.MaxAttempts != 2 || got.BaseMs != 100 {
		t.Fatalf("without a policy of its own: %+v", got)
	}
	if got := triggerRetryPolicy(carried(map[string]any{"max_attempts": 4, "base_ms": 7}), fallback); got.MaxAttempts != 4 || got.BaseMs != 7 {
		t.Fatalf("a policy that came through the queue: %+v", got)
	}
	if got := triggerRetryPolicy(carried(domain.RetryPolicy{MaxAttempts: 5}), fallback); got.MaxAttempts != 5 {
		t.Fatalf("a typed policy: %+v", got)
	}
	// Out of range, or not a policy at all: the installation's applies.
	for _, bad := range []any{map[string]any{"max_attempts": -1}, map[string]any{"jitter_pct": 500}, "three", 3} {
		if got := triggerRetryPolicy(carried(bad), fallback); got.MaxAttempts != 2 {
			t.Errorf("policy %v was taken: %+v", bad, got)
		}
	}
	// No policy runs a function more often than the queue delivers.
	for name, got := range map[string]domain.RetryPolicy{
		"of the installation": triggerRetryPolicy(domain.InvocationRequest{}, domain.RetryPolicy{MaxAttempts: 64}),
		"of the invocation":   triggerRetryPolicy(carried(map[string]any{"max_attempts": 64}), fallback),
	} {
		if got.MaxAttempts != maxRetryAttempts {
			t.Errorf("a policy %s with 64 attempts gives %d", name, got.MaxAttempts)
		}
	}
}

type fixedRand float64

func (r fixedRand) Float64() float64 { return float64(r) }

func TestBackoffDoublesUpToItsCap(t *testing.T) {
	policy := domain.RetryPolicy{BaseMs: 100, MaxMs: 1000, JitterPct: 0, MaxAttempts: 9}
	for attempt, want := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 4: 800 * time.Millisecond, 5: time.Second, 60: time.Second} {
		if got := computeBackoff(policy, attempt, nil); got != want {
			t.Errorf("after attempt %d: %v, want %v", attempt, got, want)
		}
	}
	jittered := domain.RetryPolicy{BaseMs: 1000, MaxMs: 10_000, JitterPct: 50}
	if low, high := computeBackoff(jittered, 1, fixedRand(0)), computeBackoff(jittered, 1, fixedRand(0.999999)); low != 500*time.Millisecond || high < 1499*time.Millisecond || high > 1500*time.Millisecond {
		t.Fatalf("jitter of 50%% gives %v to %v", low, high)
	}
	if capped := computeBackoff(domain.RetryPolicy{BaseMs: 900, MaxMs: 1000, JitterPct: 50}, 1, fixedRand(0.999999)); capped != time.Second {
		t.Fatalf("jitter went past max_ms: %v", capped)
	}
}
