package invoker

import (
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Work that the control plane recorded as queued runs when the invoker takes
// it from the queue: its record goes from queued to running to its outcome,
// and a second delivery finds the outcome instead of running it again.
func TestAQueuedActivationRunsOnceAndEnds(t *testing.T) {
	b := newBench(t, nil)
	b.publish("once", counting("ctr:once", 0), 1, 1000)
	req := queued("once")
	req.Ref.Version = 1
	if ok, err := b.store.StartActivation(t.Context(), invocation.Queued(req, time.Now().UnixMilli()), time.Hour); err != nil || !ok {
		t.Fatalf("the queued record: %v, %v", ok, err)
	}

	outcome := b.deliver(req, 1)
	result, ok := outcome.Result.(domain.InvocationResult)
	if !ok || outcome.Failed || result.Status != "success" || result.Result.Body != "run 1" {
		t.Fatalf("the delivery: %+v", outcome)
	}
	rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || rec.Status != "success" || !rec.Finished() || rec.EndMS == 0 {
		t.Fatalf("the record after the run = %+v, %v", rec, err)
	}

	again := b.deliver(req, 2)
	if repeated, ok := again.Result.(domain.InvocationResult); !ok || again.Failed || repeated.Result.Body != "run 1" || b.runs("ctr:once") != 1 {
		t.Fatalf("a second delivery: %+v, %d runs", again, b.runs("ctr:once"))
	}
}

// Whoever watches an activation in this process is told once its final state
// is on record, for a caller that waits and for queued work alike.
func TestTheExecutorTellsWhoWatchesAnActivation(t *testing.T) {
	b := newBench(t, nil)
	b.exec.watchers = &activations.Hub{}
	b.publish("told", counting("ctr:told", 0), 1, 1000)
	for _, req := range []domain.InvocationRequest{waiting("told", time.Second), queued("told")} {
		finished, stop := b.exec.Watch(testTenant, req.ActivationID)
		if req.CallerWaits() {
			if _, err := b.exec.Invoke(t.Context(), req); err != nil {
				t.Fatal(err)
			}
		} else {
			b.deliver(req, 1)
		}
		select {
		case <-finished:
		default:
			t.Fatalf("%s: the watch was not told", req.Trigger.Type)
		}
		stop()
	}
}

// Queued work whose function is gone before it runs fails for good, and its
// queued record ends with CS_NOT_FOUND instead of staying queued.
func TestAQueuedActivationOfAFunctionThatIsGoneEnds(t *testing.T) {
	b := newBench(t, nil)
	b.exec.watchers = &activations.Hub{}
	b.publish("gone", counting("ctr:gone", 0), 1, 1000)
	req := queued("gone")
	if ok, err := b.store.StartActivation(t.Context(), invocation.Queued(req, 1), time.Hour); err != nil || !ok {
		t.Fatalf("the queued record: %v, %v", ok, err)
	}
	if err := b.store.SoftDeleteFunction(t.Context(), testTenant, "default", "gone", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	finished, stop := b.exec.Watch(testTenant, req.ActivationID)
	defer stop()
	if outcome := b.deliver(req, 1); !outcome.Failed || outcome.RetryAfter != 0 {
		t.Fatalf("the delivery: %+v", outcome)
	}
	rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || rec.Status != "error" || rec.Error == nil || rec.Error.Type != string(cserrors.CSNotFound) || rec.EndMS == 0 {
		t.Fatalf("the record = %+v, %v", rec, err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("the watch was not told")
	}
	if b.runs("ctr:gone") != 0 {
		t.Fatal("the function ran")
	}
}
