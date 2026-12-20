package poller

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// fakeCadenceFrontend is a Cadence frontend over HTTP that hands out one
// activity task and sends the tokens of the activities it was answered for
// to the returned channel.
func fakeCadenceFrontend(t *testing.T, task cadence.ActivityTask) (addr string, answered <-chan string) {
	t.Helper()
	tokens := make(chan string, 4)
	var handed atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/poll-activity-task", func(w http.ResponseWriter, r *http.Request) {
		if !handed.Swap(true) {
			_ = json.NewEncoder(w).Encode(map[string]any{"task": task})
			return
		}
		// A long poll that ends without work.
		select {
		case <-r.Context().Done():
		case <-time.After(50 * time.Millisecond):
		}
		_, _ = w.Write([]byte(`{"task":null}`))
	})
	answer := func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			TaskToken string `json:"task_token"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		tokens <- body.TaskToken
		_, _ = w.Write([]byte(`{}`))
	}
	mux.HandleFunc("/v1/respond-activity-completed", answer)
	mux.HandleFunc("/v1/respond-activity-failed", answer)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL, tokens
}

// pollerDeps are the dependencies of a poller role that serves one binding
// against the Cadence frontend at addr and runs its activities on invoker.
func pollerDeps(addr string, grace time.Duration, invoker invoke.Invoker) roles.Deps {
	cfg := config.Config{}
	cfg.Server.ShutdownGraceMS = int(grace / time.Millisecond)
	cfg.CSCadencePoller.Cadence.Addr = addr
	cfg.CSCadencePoller.RefreshSeconds = 1
	cfg.CSCadencePoller.Heartbeat.MaxPerSecond = 1
	binding := domain.WorkerBinding{
		Tenant: "t1", Namespace: "n1", Name: "w1", Enabled: true,
		Domain: "d1", Tasklist: "tl1", WorkerID: "wid1",
		ActivityMap: map[string]domain.Ref{"A": {Function: "fn1", Alias: "prod"}},
	}
	binding.Pollers.Activity = 1
	binding.Limits.MaxInflightTasks = 1
	store := &testutil.FakePersistence{
		ListAllWorkerBindingsFn: func(context.Context) ([]domain.WorkerBinding, error) {
			return []domain.WorkerBinding{binding}, nil
		},
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Config: domain.VersionConfig{
				TimeoutMS: 30_000,
				Authz:     domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}},
			}}, nil
		},
		PingFn: func(context.Context) error { return nil },
	}
	return roles.Deps{Config: cfg, Store: store, Broker: &testutil.FakeMessaging{}, Invoker: invoker}
}

// reservePollerPort skips the test when the poller's own port is taken.
func reservePollerPort(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", ":8084")
	if err != nil {
		t.Skipf("unable to reserve :8084: %v", err)
	}
	_ = ln.Close()
}

// When the process stops, the poller does not return before the activities
// it accepted were answered to Cadence, as long as the shutdown grace lasts.
func TestRunWaitsForTheActivitiesInFlight(t *testing.T) {
	reservePollerPort(t)
	addr, answered := fakeCadenceFrontend(t, cadence.ActivityTask{TaskToken: "tok-stop", ActivityType: "A"})
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	deps := pollerDeps(addr, 5*time.Second, invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		once.Do(func() { close(started) })
		<-release
		return domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: http.StatusOK, Body: "done"}}, nil
	}))
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	ran := make(chan error, 1)
	go func() { ran <- Run(ctx, deps) }()

	receive(t, started, "the activity to start")
	stop()
	select {
	case err := <-ran:
		t.Fatalf("Run returned (%v) while an activity was in flight", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := receive(t, ran, "Run to return"); err != nil {
		t.Fatalf("Run: %v", err)
	}
	select {
	case token := <-answered:
		if token != "tok-stop" {
			t.Fatalf("cadence was answered for %q, want tok-stop", token)
		}
	default:
		t.Fatal("Run returned before the activity was answered to Cadence")
	}
}

// An activity that outlasts the shutdown grace does not keep the poller from
// returning.
func TestRunStopsWaitingWhenTheGraceEnds(t *testing.T) {
	reservePollerPort(t)
	addr, _ := fakeCadenceFrontend(t, cadence.ActivityTask{TaskToken: "tok-slow", ActivityType: "A"})
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var once sync.Once
	deps := pollerDeps(addr, 200*time.Millisecond, invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		once.Do(func() { close(started) })
		<-release
		return domain.InvocationResult{Status: "success"}, nil
	}))
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	ran := make(chan error, 1)
	go func() { ran <- Run(ctx, deps) }()

	receive(t, started, "the activity to start")
	stop()
	if err := receive(t, ran, "Run to return after the grace"); err != nil {
		t.Fatalf("Run: %v", err)
	}
}
