package poller

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// TestPollLoopReusesActivationIDForSameTaskToken verifies the dedup
// contract: two Cadence deliveries of the same task_token must resolve to
// the same activation_id so heartbeats and respond callbacks line up.
func TestPollLoopReusesActivationIDForSameTaskToken(t *testing.T) {
	invocations := make(chan domain.InvocationRequest, 2)
	// The first delivery is still running when the second one arrives: an
	// activity that finished would be replayed from the dedup store instead.
	release := make(chan struct{})
	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{
				Config: domain.VersionConfig{
					TimeoutMS: 200,
					Authz: domain.VersionAuthz{
						InvokeCadenceRoles: []string{"role:cadence"},
					},
				},
			}, nil
		},
	}
	calls := int32(0)
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
			n := atomic.AddInt32(&calls, 1)
			if n > 2 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &cadence.ActivityTask{
				TaskToken:    "token-X",
				Domain:       "d",
				Tasklist:     "tl",
				ActivityType: "A",
				Attempt:      int(n),
			}, nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invocations <- req
		<-release
		return domain.InvocationResult{Status: "success"}, nil
	})
	binding := domain.WorkerBinding{
		Tenant:      "t1",
		Namespace:   "n1",
		Name:        "w1",
		ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}},
	}
	sem := make(chan struct{}, 2)
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		defer close(done)
		p.pollLoop(ctx, binding, sem)
	}()
	first := <-invocations
	second := <-invocations
	cancel()
	<-done
	close(release)

	if first.ActivationID == "" || first.ActivationID != second.ActivationID {
		t.Fatalf("retried task_token must reuse activation_id; first=%q second=%q",
			first.ActivationID, second.ActivationID)
	}
}

// TestPollLoopReplaysCachedCompletionForCompletedToken verifies the second
// half of the contract: once a task has produced a terminal result, a
// redelivery of the same task_token must respond to Cadence with the cached
// completion rather than invoking the function again.
func TestPollLoopReplaysCachedCompletionForCompletedToken(t *testing.T) {
	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{
				Config: domain.VersionConfig{
					TimeoutMS: 200,
					Authz: domain.VersionAuthz{
						InvokeCadenceRoles: []string{"role:cadence"},
					},
				},
			}, nil
		},
	}
	invocations := int32(0)
	var completedToken string
	completedPayload := make(chan []byte, 1)
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
		completedFn: func(ctx context.Context, taskToken string, payload []byte) error {
			_ = ctx
			completedToken = taskToken
			select {
			case completedPayload <- payload:
			default:
			}
			return nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	p.invoker = invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		atomic.AddInt32(&invocations, 1)
		return domain.InvocationResult{Status: "success"}, nil
	})

	// Pre-seed the dedup store with a terminal result keyed by the token
	// hash, exactly as completeActivity would after a successful activation.
	tokenHash := hashToken("token-replay")
	cached, _ := json.Marshal(cadenceCachedResult{
		Status: "success",
		Result: &domain.FunctionResponse{StatusCode: 201, Body: "cached"},
	})
	if _, err := p.idemStore.Reserve(context.Background(), tokenHash, "act_cached", tokenHash, time.Hour); err != nil {
		t.Fatalf("seed reserve: %v", err)
	}
	if err := p.idemStore.Commit(context.Background(), tokenHash, tokenHash, cached, ""); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// Drive the pollLoop synchronously by handing it a single task.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	delivered := false
	client.pollFn = func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
		if delivered {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		delivered = true
		return &cadence.ActivityTask{TaskToken: "token-replay", ActivityType: "A"}, nil
	}
	binding := domain.WorkerBinding{
		Tenant:      "t1",
		Namespace:   "n1",
		Name:        "w1",
		ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}},
	}
	sem := make(chan struct{}, 1)
	go func() {
		// Wait for the replay to happen then cancel the loop.
		select {
		case <-completedPayload:
		case <-time.After(2 * time.Second):
		}
		cancel()
	}()
	p.pollLoop(ctx, binding, sem)

	if n := atomic.LoadInt32(&invocations); n != 0 {
		t.Fatalf("dedup-hit token must not be invoked again; invocations=%d", n)
	}
	if completedToken != "token-replay" {
		t.Fatalf("expected cached completion to be sent for token-replay, got %q", completedToken)
	}
}

// TestCompleteActivityPersistsTerminalDedupRecord verifies the dual: once a
// result arrives, the dedup store is updated so subsequent redeliveries can
// replay (see TestPollLoopReplaysCachedCompletionForCompletedToken).
func TestCompleteActivityPersistsTerminalDedupRecord(t *testing.T) {
	store := &testutil.FakePersistence{}
	broker := &testutil.FakeMessaging{}
	client := &fakeCadenceClient{}
	p := newTestPoller(store, broker, client)

	tokenHash := "hash-success"
	if _, err := p.idemStore.Reserve(context.Background(), tokenHash, "act-success", tokenHash, time.Hour); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	p.activities.add("act-success", taskInfo{
		Tenant:    "t1",
		Namespace: "n1",
		TaskToken: "token-success",
		TaskHash:  tokenHash,
		Semaphore: sem,
	})
	if err := p.completeActivity(context.Background(), domain.InvocationResult{
		ActivationID: "act-success",
		Status:       "success",
		Result:       &domain.FunctionResponse{StatusCode: 200, Body: "ok"},
	}); err != nil {
		t.Fatalf("completeActivity: %v", err)
	}
	rec, ok := p.idemStore.Get(context.Background(), tokenHash)
	if !ok || !rec.Terminal {
		t.Fatalf("expected terminal dedup record after success; got rec=%+v ok=%v", rec, ok)
	}
	var cached cadenceCachedResult
	if err := json.Unmarshal(rec.Result, &cached); err != nil {
		t.Fatalf("decode cached result: %v", err)
	}
	if cached.Status != "success" || cached.Result == nil || cached.Result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected cached result: %+v", cached)
	}
}
