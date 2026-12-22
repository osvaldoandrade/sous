package poller

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// Cadence may deliver a task again while its first delivery runs. Each
// delivery takes a slot of the binding and gives it back when its invocation
// ends, and Cadence is answered once.
func TestADuplicateDeliveryGivesBackItsSlot(t *testing.T) {
	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Config: domain.VersionConfig{TimeoutMS: 1000, Authz: domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}}}}, nil
		},
	}
	var answers atomic.Int32
	client := &fakeCadenceClient{completedFn: func(context.Context, string, []byte) error {
		answers.Add(1)
		return nil
	}}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	p.invoker = invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		started <- struct{}{}
		<-release
		return domain.InvocationResult{Status: "success"}, nil
	})
	binding := domain.WorkerBinding{Tenant: "t1", Namespace: "n1", Name: "w1", ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}}}
	sem := make(chan struct{}, 2)
	for range 2 {
		sem <- struct{}{}
		p.startActivity(t.Context(), binding, sem, &cadence.ActivityTask{TaskToken: []byte("same-token"), ActivityType: "A"})
	}
	receive(t, started, "the first delivery")
	receive(t, started, "the second delivery")
	close(release)
	p.work.Wait()
	if len(sem) != 0 || p.activities.count() != 0 {
		t.Fatalf("after both deliveries: %d slots held, %d activities tracked, want none", len(sem), p.activities.count())
	}
	if n := answers.Load(); n != 1 {
		t.Fatalf("cadence was answered %d times, want once", n)
	}
}
