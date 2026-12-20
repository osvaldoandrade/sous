package invoker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// createFunction stores the record of a function, which must exist for its
// versions to run.
func (b *bench) createFunction(tenant, name string) {
	b.t.Helper()
	err := b.store.CreateFunction(context.Background(), api.FunctionRecord{Tenant: tenant, Namespace: "default", Name: name})
	if err != nil && !errors.Is(err, persistence.ErrExists) {
		b.t.Fatal(err)
	}
}

// A deleted function runs on no path: not for a caller that waits, not from
// the queue, a schedule or a subscription. The callers that wait are told
// CS_NOT_FOUND; queued work is answered as failed, not returned to the queue,
// because no later delivery will find the function.
func TestADeletedFunctionRunsNowhere(t *testing.T) {
	ctx := context.Background()
	b := newBench(t, nil)
	b.publish("gone", counting("ctr:gone", 0), 1, 5000)
	tick := b.schedule("nightly", "gone", func(rec *api.ScheduleRecord) { rec.OverlapPolicy = "parallel" })
	if err := b.store.SoftDeleteFunction(ctx, testTenant, "default", "gone", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}

	t.Run("a caller that waits", func(t *testing.T) {
		if _, err := b.exec.Invoke(ctx, waiting("gone", 5*time.Second)); codeOf(err) != cserrors.CSNotFound {
			t.Fatalf("err = %v, want %s", err, cserrors.CSNotFound)
		}
	})
	for name, handle := range map[string]func() (messaging.Outcome, error){
		"the queue": func() (messaging.Outcome, error) {
			return b.exec.handleQueued(ctx, messaging.Delivery{Number: 1}, queued("gone"))
		},
		"a schedule": func() (messaging.Outcome, error) {
			return b.exec.handleScheduleTick(ctx, tick("tick-1", 1))
		},
		"a subscription": func() (messaging.Outcome, error) {
			binding := api.SubscriptionBinding{Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders",
				FunctionRef: api.ScheduleRef{Function: "gone", Alias: "prod"}}
			return b.exec.subscriptionHandler(binding)(ctx, message("task-1", `{}`, 1))
		},
	} {
		t.Run(name, func(t *testing.T) {
			outcome, err := handle()
			if err != nil || !outcome.Failed || outcome.RetryAfter != 0 {
				t.Fatalf("outcome = %+v, %v; want it failed for good", outcome, err)
			}
		})
	}
	if n := b.runs("ctr:gone"); n != 0 {
		t.Fatalf("the deleted function ran %d times", n)
	}
}
