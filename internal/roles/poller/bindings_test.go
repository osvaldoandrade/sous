package poller

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// A binding that changes is restarted with its new settings, one that does
// not change is left running, and one that is gone stops.
func TestRefreshBindingsRestartsAChangedBinding(t *testing.T) {
	binding := func(tasklist string) domain.WorkerBinding {
		b := domain.WorkerBinding{
			Tenant: "t1", Namespace: "n1", Name: "w1", Enabled: true,
			Domain: "d1", Tasklist: tasklist, WorkerID: "wid1",
			ActivityMap: map[string]domain.Ref{"A": {Function: "fn1", Alias: "prod"}},
		}
		b.Pollers.Activity = 1
		b.Limits.MaxInflightTasks = 1
		return b
	}
	var mu sync.Mutex
	stored := []domain.WorkerBinding{binding("tl-old")}
	setStored := func(bindings ...domain.WorkerBinding) {
		mu.Lock()
		defer mu.Unlock()
		stored = bindings
	}
	store := &testutil.FakePersistence{
		ListAllWorkerBindingsFn: func(context.Context) ([]domain.WorkerBinding, error) {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(stored), nil
		},
	}
	type poll struct {
		tasklist string
		ctx      context.Context
	}
	polls := make(chan poll, 16)
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, _, tasklist, _ string) (*cadence.ActivityTask, error) {
			polls <- poll{tasklist, ctx}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	refresh := func() {
		t.Helper()
		if err := p.refreshBindings(ctx); err != nil {
			t.Fatalf("refreshBindings: %v", err)
		}
	}
	stopped := func(ctx context.Context, what string) {
		t.Helper()
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatalf("%s was not stopped", what)
		}
	}

	refresh()
	old := receive(t, polls, "the poll of the binding")
	if old.tasklist != "tl-old" {
		t.Fatalf("the binding polls %q, want tl-old", old.tasklist)
	}

	setStored(binding("tl-new"))
	refresh()
	stopped(old.ctx, "the poll loop of the old settings")
	current := receive(t, polls, "the poll of the changed binding")
	if current.tasklist != "tl-new" {
		t.Fatalf("the changed binding polls %q, want tl-new", current.tasklist)
	}

	// Nothing changed: the binding keeps its poll loop.
	refresh()
	select {
	case again := <-polls:
		t.Fatalf("an unchanged binding was started again, polling %q", again.tasklist)
	case <-time.After(200 * time.Millisecond):
	}
	if current.ctx.Err() != nil {
		t.Fatal("the poll loop of an unchanged binding was stopped")
	}

	setStored()
	refresh()
	stopped(current.ctx, "the poll loop of a removed binding")
}
