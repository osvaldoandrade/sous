package poller

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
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

// lockedLog is a log that the poll loops may write while the test reads it.
type lockedLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// No task is taken for a binding whose tenant does not own its domain, of
// either kind, while the bindings of owned domains are polled. The poller
// logs each binding it leaves out once, not at every refresh, and counts
// them. Restarted with the domain given to the tenant, as after the operator
// gave it in the configuration, it polls the binding.
func TestABindingOfADomainItsTenantDoesNotOwnIsNotPolled(t *testing.T) {
	binding := func(tenant, name, cadenceDomain, kind string) domain.WorkerBinding {
		b := domain.WorkerBinding{
			Tenant: tenant, Namespace: "n1", Name: name, Enabled: true, Kind: kind,
			Domain: cadenceDomain, Tasklist: "tl-" + name, WorkerID: "wid1",
			ActivityMap: map[string]domain.Ref{"A": {Function: "fn1", Alias: "prod"}},
		}
		b.Pollers.Activity = 1
		b.Limits.MaxInflightTasks = 1
		return b
	}
	store := &testutil.FakePersistence{
		ListAllWorkerBindingsFn: func(context.Context) ([]domain.WorkerBinding, error) {
			return []domain.WorkerBinding{
				binding("t1", "owned", "d1", domain.CadenceBindingKindActivity),
				// t2 names the domain of t1, with both kinds of binding.
				binding("t2", "acts-of-t1", "d1", domain.CadenceBindingKindActivity),
				binding("t2", "flows-of-t1", "d1", domain.CadenceBindingKindWorkflow),
				binding("t1", "nobodys", "d9", domain.CadenceBindingKindActivity),
			}, nil
		},
	}
	// start runs a poller over the bindings, as a process started with
	// domains, through two refreshes, and returns the task lists it polls, its
	// log and its metrics.
	start := func(domains domain.CadenceDomains) (map[string]bool, string, string) {
		t.Helper()
		polled := make(chan string, 16)
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, _, tasklist, _ string) (*cadence.ActivityTask, error) {
				polled <- tasklist
				<-ctx.Done()
				return nil, ctx.Err()
			},
			pollDecisionFn: func(ctx context.Context, _, tasklist, _ string) (*cadence.DecisionTask, error) {
				polled <- tasklist
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		deps := testDeps(store, &testutil.FakeMessaging{}, client)
		deps.CadenceDomains, deps.Metrics = domains, observability.NewMetrics()
		log := &lockedLog{}
		p := newPoller(deps, observability.NewLoggerWithWriter("test", log))
		ctx, cancel := context.WithCancel(context.Background())
		defer func() {
			cancel()
			p.work.Wait()
		}()
		for range 2 {
			if err := p.refreshBindings(ctx); err != nil {
				t.Fatalf("refreshBindings: %v", err)
			}
		}
		tasklists := map[string]bool{}
		for len(tasklists) < len(p.running) {
			tasklists[receive(t, polled, "the polls of the bindings that run")] = true
		}
		select {
		case other := <-polled:
			t.Fatalf("the task list %s was polled again, or by a binding that does not run", other)
		case <-time.After(300 * time.Millisecond):
		}
		w := httptest.NewRecorder()
		deps.Metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return tasklists, log.String(), w.Body.String()
	}
	leftOut := func(log, binding, cadenceDomain string) int {
		return strings.Count(log, fmt.Sprintf(`worker binding %s is not polled: its tenant does not own the Cadence domain \"%s\" (cs_cadence_poller.tenant_domains)`, binding, cadenceDomain))
	}

	tasklists, log, metrics := start(domain.CadenceDomains{"t1": {"d1"}})
	if !maps.Equal(tasklists, map[string]bool{"tl-owned": true}) {
		t.Fatalf("polled the task lists %v, want only tl-owned", tasklists)
	}
	for binding, cadenceDomain := range map[string]string{"t2/n1/acts-of-t1": "d1", "t2/n1/flows-of-t1": "d1", "t1/n1/nobodys": "d9"} {
		if n := leftOut(log, binding, cadenceDomain); n != 1 {
			t.Errorf("after two refreshes the log says %d times that %s is not polled, want once:\n%s", n, binding, log)
		}
	}
	if !strings.Contains(metrics, "cs_cadence_bindings_unowned 3\n") {
		t.Errorf("the metrics do not count the 3 bindings left out:\n%s", metrics)
	}

	tasklists, log, metrics = start(domain.CadenceDomains{"t1": {"d1", "d9"}})
	if !maps.Equal(tasklists, map[string]bool{"tl-owned": true, "tl-nobodys": true}) {
		t.Fatalf("restarted with d9 given to t1, the poller polls %v, want tl-owned and tl-nobodys", tasklists)
	}
	if leftOut(log, "t1/n1/nobodys", "d9") != 0 || !strings.Contains(metrics, "cs_cadence_bindings_unowned 2\n") {
		t.Fatalf("restarted with d9 given to t1, the log says\n%s\nand the metrics\n%s", log, metrics)
	}
}
