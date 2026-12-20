package poller

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The invocation of an activity carries the token of its task, by which the
// invoker records the heartbeats of the function in Cadence: any process may
// record them, whichever poller took the task.
func TestTheInvocationOfAnActivityCarriesItsTaskToken(t *testing.T) {
	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Config: domain.VersionConfig{TimeoutMS: 1000, Authz: domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}}}}, nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, &fakeCadenceClient{})
	invoked := make(chan domain.InvocationRequest, 1)
	p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invoked <- req
		return domain.InvocationResult{Status: "success"}, nil
	})
	binding := domain.WorkerBinding{Tenant: "t1", Namespace: "n1", Name: "w1", ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}}}
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	p.startActivity(t.Context(), binding, sem, &cadence.ActivityTask{TaskToken: []byte("task-7"), ActivityType: "A"})
	req := receive(t, invoked, "the invocation")
	if string(req.CadenceTaskToken) != "task-7" {
		t.Fatalf("the invocation carries the task token %q, want task-7", req.CadenceTaskToken)
	}
	if _, seen := req.Trigger.Source["taskToken"]; seen {
		t.Fatal("the function sees the task token in its trigger")
	}
	p.work.Wait()
}

// A function that ended on the cancellation a heartbeat reported answers its
// activity as canceled; any other failure fails it.
func TestACanceledActivityIsAnsweredAsCanceled(t *testing.T) {
	var canceled, failed []string
	client := &fakeCadenceClient{
		canceledFn: func(_ context.Context, token string, details []byte) error {
			canceled = append(canceled, token+" "+string(details))
			return nil
		},
		failedFn: func(_ context.Context, token, reason string, _ []byte) error {
			failed = append(failed, token+" "+reason)
			return nil
		},
	}
	p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
	sem := make(chan struct{}, 2)
	sem <- struct{}{}
	sem <- struct{}{}
	p.activities.add("act-canceled", taskInfo{TaskToken: []byte("tok-c"), Semaphore: sem})
	p.activities.add("act-failed", taskInfo{TaskToken: []byte("tok-f"), Semaphore: sem})
	for _, res := range []domain.InvocationResult{
		{ActivationID: "act-canceled", Status: "error", Error: &domain.InvocationError{Type: runtime.ErrorTypeActivityCanceled, Message: "canceled"}},
		{ActivationID: "act-failed", Status: "error", Error: &domain.InvocationError{Type: "Exception", Message: "boom"}},
	} {
		if err := p.completeActivity(t.Context(), res); err != nil {
			t.Fatal(err)
		}
	}
	if len(canceled) != 1 || canceled[0] != `tok-c {"type":"ActivityCanceled","message":"canceled"}` {
		t.Fatalf("canceled = %q", canceled)
	}
	if len(failed) != 1 || failed[0] != "tok-f error" || len(sem) != 0 {
		t.Fatalf("failed = %q, %d slots held", failed, len(sem))
	}
}
