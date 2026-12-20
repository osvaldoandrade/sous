package poller

import (
	"context"
	"encoding/base64"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/vmihailenco/msgpack/v5"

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
	// The first delivery is still running when the second one arrives.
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

// A task delivered again after its activity finished goes to the invoker
// under the same activation, and Cadence gets what the invoker answers for
// it: the outcome stored in the activation's record, which survives a restart
// of the poller. The poller keeps no copy of its own, so the answer goes
// through the binding's output codec like any other.
func TestARedeliveredTaskIsAnsweredThroughItsActivation(t *testing.T) {
	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Config: domain.VersionConfig{
				TimeoutMS: 200,
				Authz:     domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}},
			}}, nil
		},
	}
	completed := make(chan []byte, 2)
	var polls atomic.Int32
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, _, _, _ string) (*cadence.ActivityTask, error) {
			switch polls.Add(1) {
			case 1:
			case 2:
				// The second delivery comes once the first was answered.
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case payload := <-completed:
					completed <- payload
				}
			default:
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &cadence.ActivityTask{TaskToken: "token-again", ActivityType: "A"}, nil
		},
		completedFn: func(_ context.Context, _ string, payload []byte) error {
			completed <- payload
			return nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	asked := make(chan string, 2)
	p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		asked <- req.ActivationID
		return domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: http.StatusOK, Body: "stored"}}, nil
	})
	binding := domain.WorkerBinding{
		Tenant: "t1", Namespace: "n1", Name: "w1", OutputCodec: "msgpack",
		ActivityMap: map[string]domain.Ref{"A": {Function: "fn", Alias: "prod"}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.pollLoop(ctx, binding, make(chan struct{}, 1))
	}()

	first := receive(t, asked, "the first delivery to reach the invoker")
	second := receive(t, asked, "the second delivery to reach the invoker")
	if first == "" || second != first {
		t.Fatalf("the deliveries reached the invoker as activations %q and %q, want one", first, second)
	}
	for i := range 2 {
		raw, err := base64.StdEncoding.DecodeString(string(receive(t, completed, "an answer to Cadence")))
		var response domain.FunctionResponse
		if err != nil || msgpack.Unmarshal(raw, &response) != nil || response.Body != "stored" {
			t.Fatalf("answer %d to Cadence = %q (%v), want the invoker's outcome in msgpack", i+1, raw, err)
		}
	}
	cancel()
	<-done
}
