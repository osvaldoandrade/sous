package invoker

import (
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// dropAll is a sampling policy that keeps no activation.
var dropAll = &domain.SamplingPolicy{Mode: domain.SamplingModeProbabilistic, Probability: 0}

// scheduled is an invocation that a schedule queued.
func scheduled(function string) domain.InvocationRequest {
	req := waiting(function, time.Second)
	req.Trigger = domain.Trigger{Type: "schedule", Source: map[string]any{}}
	return req
}

// recordOf reads the activation of req, and reports whether there is one.
func (b *bench) recordOf(req domain.InvocationRequest) (domain.Activation, bool) {
	b.t.Helper()
	rec, err := b.store.GetActivation(b.t.Context(), req.Tenant, req.ActivationID)
	if errors.Is(err, persistence.ErrNotFound) {
		return domain.Activation{}, false
	}
	if err != nil {
		b.t.Fatal(err)
	}
	return rec, true
}

// The sampling policy of a version decides what is kept of its activations
// when their trigger carries none, and the trigger's decides when it carries
// one. The caller gets its answer either way.
func TestTheSamplingOfTheVersionApplies(t *testing.T) {
	b := newBench(t, nil)
	b.publishFor(testTenant, "dropped", counting("ctr:dropped", 0), domain.VersionConfig{TimeoutMS: 1000, Sampling: dropAll})
	tail := &domain.SamplingPolicy{Mode: domain.SamplingModeTail, TailOnError: true}
	b.publishFor(testTenant, "tail", counting("ctr:tail", 0), domain.VersionConfig{TimeoutMS: 1000, Sampling: tail})

	call := waiting("dropped", time.Second)
	if result, err := b.exec.Invoke(t.Context(), call); err != nil || result.Result == nil || result.Result.Body != "run 1" {
		t.Fatalf("Invoke = %+v, %v", result, err)
	}
	if rec, ok := b.recordOf(call); ok {
		t.Fatalf("a call of a version that keeps nothing was recorded: %+v", rec)
	}
	kept := waiting("dropped", time.Second)
	kept.Trigger.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeAlways}
	if _, err := b.exec.Invoke(t.Context(), kept); err != nil {
		t.Fatal(err)
	}
	if rec, ok := b.recordOf(kept); !ok || rec.SamplingDecision != domain.SamplingDecisionAlways || rec.Result == nil {
		t.Fatalf("a call whose trigger keeps everything: %+v, recorded %v", rec, ok)
	}
	tick := scheduled("dropped")
	if outcome := b.deliver(tick, 1); outcome.Failed {
		t.Fatalf("a tick: %+v", outcome)
	}
	if rec, ok := b.recordOf(tick); ok {
		t.Fatalf("a tick of a version that keeps nothing was recorded: %+v", rec)
	}

	// Tail sampling keeps a success without its result.
	reduced := waiting("tail", time.Second)
	if result, err := b.exec.Invoke(t.Context(), reduced); err != nil || result.Result == nil {
		t.Fatalf("Invoke = %+v, %v", result, err)
	}
	if rec, ok := b.recordOf(reduced); !ok || rec.SamplingDecision != domain.SamplingDecisionTail || rec.Result != nil || rec.Status != "success" {
		t.Fatalf("a success of a version sampled at its tail: %+v, recorded %v", rec, ok)
	}
}

// The record of an invocation that is read back as its outcome is kept in
// full whatever the sampling says: that of a call with an Idempotency-Key,
// whose repeat is answered with it; of a Cadence activity, which Cadence may
// deliver again; and of an asynchronous API call, whose caller reads it.
func TestTheRecordsThatAreReadBackAreKeptWhateverTheSampling(t *testing.T) {
	b := newBench(t, nil)
	b.publishFor(testTenant, "dropped", counting("ctr:dropped", 0), domain.VersionConfig{TimeoutMS: 1000, Sampling: dropAll})
	keyed := waiting("dropped", time.Second)
	keyed.Keyed = true
	activity := waiting("dropped", time.Second)
	activity.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	asked := waiting("dropped", time.Second)
	asked.Keyed = true
	asked.Trigger.Sampling = dropAll
	for name, req := range map[string]domain.InvocationRequest{
		"a call with an Idempotency-Key":           keyed,
		"a Cadence activity":                       activity,
		"an asynchronous API call":                 queued("dropped"),
		"a keyed call whose trigger keeps nothing": asked,
	} {
		t.Run(name, func(t *testing.T) {
			if req.CallerWaits() {
				if _, err := b.exec.Invoke(t.Context(), req); err != nil {
					t.Fatal(err)
				}
			} else if outcome := b.deliver(req, 1); outcome.Failed {
				t.Fatalf("delivery: %+v", outcome)
			}
			rec, ok := b.recordOf(req)
			if !ok || rec.Status != "success" || rec.Result == nil || rec.SamplingDecision != domain.SamplingDecisionAlways {
				t.Fatalf("the record = %+v, recorded %v; want it in full", rec, ok)
			}
		})
	}
}

// Queued work whose retry policy allows more than one attempt is recorded in
// full, whatever the sampling of its version says: the attempts are counted
// by their records.
func TestQueuedWorkThatMayRetryIsRecordedWhateverTheVersionSays(t *testing.T) {
	b := newBench(t, threeAttempts)
	b.publishFor(testTenant, "flaky", counting("ctr:flaky", 1), domain.VersionConfig{TimeoutMS: 1000, Sampling: dropAll})
	tick := scheduled("flaky")
	if outcome := b.deliver(tick, 1); outcome.Failed || outcome.RetryAfter <= 0 {
		t.Fatalf("the failed attempt: %+v, want the message back", outcome)
	}
	if rec, ok := b.recordOf(tick); !ok || rec.Status != "error" {
		t.Fatalf("the record of the failed attempt = %+v, recorded %v", rec, ok)
	}
}
