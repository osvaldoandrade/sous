package poller

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// readsStore is a store that notes every read of a function, an alias, a
// version and a bundle.
func readsStore(t *testing.T, reads *[]string, mu *sync.Mutex) *testutil.FakePersistence {
	bundle := buildWorkflowBundle(t, `export default function() { return {} }`)
	note := func(what string) {
		mu.Lock()
		defer mu.Unlock()
		*reads = append(*reads, what)
	}
	return &testutil.FakePersistence{
		GetFunctionFn: func(context.Context, string, string, string) (domain.Function, error) {
			note("function")
			return domain.Function{}, nil
		},
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
			note("alias")
			return 3, nil
		},
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			note("version")
			return domain.Version{SHA256: bundleSHA(bundle), Config: domain.VersionConfig{TimeoutMS: 500, Authz: domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}}}}, nil
		},
		GetBundleFn: func(context.Context, string, string, string, string) ([]byte, error) {
			note("bundle")
			return bundle, nil
		},
	}
}

// The poller reads what it read before it resolved with the resolver of the
// invocations: the alias and the version of an activity, the function
// before them for a workflow, and the bundle of a workflow once.
func TestResolvingATaskReadsTheStorageAsBefore(t *testing.T) {
	var (
		mu    sync.Mutex
		reads []string
	)
	p := newTestPoller(readsStore(t, &reads, &mu), &testutil.FakeMessaging{}, &fakeCadenceClient{})
	binding := domain.WorkerBinding{Tenant: "t1", Namespace: "default", ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}}}
	taken := func() string {
		mu.Lock()
		defer mu.Unlock()
		got := strings.Join(reads, ",")
		reads = nil
		return got
	}

	target, failure := p.resolveActivity(t.Context(), binding, "A")
	if failure != nil || target.Ref() != (domain.Ref{Function: "fn", Alias: "prod", Version: 3}) {
		t.Fatalf("activity resolved to %+v, %v", target.Ref(), failure)
	}
	if got := taken(); got != "alias,version" {
		t.Fatalf("an activity read %s", got)
	}
	if _, _, err := p.resolveWorkflow(t.Context(), binding, &cadence.DecisionTask{WorkflowType: "A"}); err != nil {
		t.Fatal(err)
	}
	if got := taken(); got != "function,alias,version" {
		t.Fatalf("a workflow read %s", got)
	}
	if _, err := p.workflowSource(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if got := taken(); got != "bundle" {
		t.Fatalf("the source of a workflow read %s", got)
	}
}

// The version the poller resolved for an activity goes with the invocation,
// so that an invoker in the same process does not read it again.
func TestTheResolvedVersionGoesWithTheActivity(t *testing.T) {
	var (
		mu    sync.Mutex
		reads []string
	)
	store := readsStore(t, &reads, &mu)
	p := newTestPoller(store, &testutil.FakeMessaging{}, &fakeCadenceClient{})
	resolved := make(chan invocation.Target, 1)
	p.invoker = invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		mu.Lock()
		reads = nil
		mu.Unlock()
		target, err := invocation.NewResolver(store, nil).Resolve(ctx, req)
		if err != nil {
			return domain.InvocationResult{}, err
		}
		resolved <- target
		return domain.InvocationResult{Status: "success"}, nil
	})
	binding := domain.WorkerBinding{Tenant: "t1", Namespace: "default", ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}}}
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	p.startActivity(t.Context(), binding, sem, &cadence.ActivityTask{TaskToken: []byte("token"), ActivityType: "A"})
	target := receive(t, resolved, "the invocation of the activity")
	p.work.Wait()
	if target.Ref() != (domain.Ref{Function: "fn", Alias: "prod", Version: 3}) {
		t.Fatalf("the invoker ran %+v", target.Ref())
	}
	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(reads, ","); got != "function" {
		t.Fatalf("the invoker read %s; the version should have come with the invocation", got)
	}
}
