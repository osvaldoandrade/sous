package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

func TestMax(t *testing.T) {
	if got := max(5, 2); got != 5 {
		t.Fatalf("max(5,2)=%d", got)
	}
	if got := max(1, 4); got != 4 {
		t.Fatalf("max(1,4)=%d", got)
	}
}

func TestPublishScheduleTickBranches(t *testing.T) {
	sch := api.ScheduleRecord{
		Tenant:        "t1",
		Namespace:     "n1",
		Name:          "sch1",
		OverlapPolicy: "skip",
		Ref:           api.ScheduleRef{Function: "fn1", Alias: "prod"},
	}

	// Inflight schedule with skip policy should not publish.
	persistence := &testutil.FakePersistence{
		GetScheduleInflightFn: func(ctx context.Context, tenant, namespace, name string) (string, error) {
			_ = ctx
			_ = tenant
			_ = namespace
			_ = name
			return "act_inflight", nil
		},
	}
	broker := &testutil.FakeMessaging{
		PublishInvocationFn: func(context.Context, api.InvocationRequest) error {
			t.Fatal("PublishInvocation should not be called when inflight exists")
			return nil
		},
	}
	s := &scheduler{store: persistence, broker: broker}
	if err := s.publishScheduleTick(context.Background(), sch, 1); err != nil {
		t.Fatalf("publishScheduleTick inflight branch returned error: %v", err)
	}

	// ResolveVersion failure should bubble up.
	persistence = &testutil.FakePersistence{
		GetScheduleInflightFn: func(context.Context, string, string, string) (string, error) { return "", nil },
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
			return 0, errors.New("resolve failed")
		},
	}
	s = &scheduler{store: persistence, broker: broker}
	if err := s.publishScheduleTick(context.Background(), sch, 1); err == nil {
		t.Fatal("expected resolve error")
	}
}

func TestTickPublishesAndPersistsState(t *testing.T) {
	var published int
	var savedState api.ScheduleState
	var inflightSet bool

	persistence := &testutil.FakePersistence{
		ListAllSchedulesFn: func(ctx context.Context) ([]api.ScheduleRecord, error) {
			_ = ctx
			return []api.ScheduleRecord{
				{
					Tenant:        "t1",
					Namespace:     "n1",
					Name:          "enabled",
					EverySeconds:  1,
					OverlapPolicy: "skip",
					Enabled:       true,
					Ref:           api.ScheduleRef{Function: "fn1", Alias: "prod"},
				},
				{
					Tenant:       "t1",
					Namespace:    "n1",
					Name:         "disabled",
					EverySeconds: 1,
					Enabled:      false,
				},
			}, nil
		},
		GetScheduleStateFn: func(ctx context.Context, tenant, namespace, name string) (api.ScheduleState, error) {
			_ = ctx
			_ = tenant
			_ = namespace
			_ = name
			return api.ScheduleState{}, nil
		},
		PutScheduleStateFn: func(ctx context.Context, tenant, namespace, name string, state api.ScheduleState) error {
			_ = ctx
			_ = tenant
			_ = namespace
			if name != "enabled" {
				t.Fatalf("unexpected schedule state write for %s", name)
			}
			savedState = state
			return nil
		},
		GetScheduleInflightFn: func(context.Context, string, string, string) (string, error) { return "", nil },
		ResolveVersionFn:      func(context.Context, string, string, string, string, int64) (int64, error) { return 2, nil },
		GetVersionFn: func(context.Context, string, string, string, int64) (api.VersionRecord, error) {
			return api.VersionRecord{
				Config: api.VersionConfig{
					TimeoutMS: 100,
					Authz: api.VersionAuthz{
						InvokeScheduleRoles: []string{"role:worker"},
					},
				},
			}, nil
		},
		SetScheduleInflightFn: func(context.Context, string, string, string, string, time.Duration) error {
			inflightSet = true
			return nil
		},
	}
	broker := &testutil.FakeMessaging{
		PublishInvocationFn: func(ctx context.Context, req api.InvocationRequest) error {
			_ = ctx
			published++
			if req.Trigger.Type != "schedule" || req.Ref.Version != 2 {
				t.Fatalf("unexpected invocation request: %+v", req)
			}
			return nil
		},
	}
	cfg := config.Config{}
	cfg.CSScheduler.MaxCatchupTick = 1
	s := &scheduler{cfg: cfg, store: persistence, broker: broker}

	if err := s.tick(context.Background()); err != nil {
		t.Fatalf("tick returned error: %v", err)
	}
	if published != 1 {
		t.Fatalf("expected 1 published invocation, got %d", published)
	}
	if !inflightSet {
		t.Fatal("expected inflight marker to be set for skip overlap policy")
	}
	if savedState.TickSeq != 1 || savedState.NextTickMS == 0 {
		t.Fatalf("unexpected persisted schedule state: %+v", savedState)
	}
}

func TestTickListSchedulesError(t *testing.T) {
	persistence := &testutil.FakePersistence{
		ListAllSchedulesFn: func(context.Context) ([]api.ScheduleRecord, error) {
			return nil, errors.New("store down")
		},
	}
	s := &scheduler{store: persistence}
	if err := s.tick(context.Background()); err == nil {
		t.Fatal("expected ListAllSchedules error")
	}
}

func TestServeHTTPReturnsWhenPortInUse(t *testing.T) {
	ln, err := net.Listen("tcp", ":8083")
	if err != nil {
		t.Skipf("unable to reserve :8083: %v", err)
	}
	defer ln.Close()

	s := &scheduler{
		store: &testutil.FakePersistence{
			PingFn: func(context.Context) error { return nil },
		},
	}
	// With port already in use, serveHTTP should return quickly.
	s.serveHTTP()
}

// The scheduler asks for the lease under one name of its own, and leads only
// while it gets it.
func TestLeaderLoopFollowsTheLease(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &scheduler{}
	holders := map[string]bool{}
	var led []bool
	answers := []struct {
		held bool
		err  error
	}{{true, nil}, {false, nil}, {true, nil}, {true, errors.New("storage down")}}
	s.store = &testutil.FakePersistence{
		AcquireLeaseFn: func(ctx context.Context, name, holder string, ttl time.Duration) (bool, error) {
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 2*time.Second {
				t.Error("a renewal may outlast the lease")
			}
			if name != "cs-scheduler" || ttl != 5*time.Second {
				t.Errorf("lease %q for %v", name, ttl)
			}
			holders[holder] = true
			led = append(led, s.isLeader.Load())
			if len(led) > len(answers) {
				cancel()
				return false, nil
			}
			answer := answers[len(led)-1]
			return answer.held, answer.err
		},
	}
	s.leaderLoop(ctx)
	if got := fmt.Sprint(led); got != "[false true false true false]" {
		t.Fatalf("the scheduler led %s", got)
	}
	if len(holders) != 1 {
		t.Fatalf("the scheduler used %d names", len(holders))
	}
}

func TestServeHTTPEndpoints(t *testing.T) {
	// Ensure port can be used before starting the fixed-port server.
	ln, err := net.Listen("tcp", ":8083")
	if err != nil {
		t.Skipf("unable to reserve :8083: %v", err)
	}
	_ = ln.Close()

	var failPing, failQueue atomic.Bool
	broker := &testutil.FakeMessaging{PingFn: func(context.Context) error {
		if failQueue.Load() {
			return errors.New("codeQ down")
		}
		return nil
	}}
	s := &scheduler{
		store: &testutil.FakePersistence{
			PingFn: func(context.Context) error {
				if failPing.Load() {
					return errors.New("down")
				}
				return nil
			},
		},
		broker: broker,
	}
	go s.serveHTTP()

	var resp *http.Response
	for attempt := 0; attempt < 30; attempt++ {
		resp, err = http.Get("http://127.0.0.1:8083/healthz")
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("healthz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status=%d", resp.StatusCode)
	}

	failPing.Store(true)
	resp, err = http.Get("http://127.0.0.1:8083/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz failure status=%d", resp.StatusCode)
	}

	failPing.Store(false)
	resp, err = http.Get("http://127.0.0.1:8083/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz success status=%d", resp.StatusCode)
	}

	// A service without its queue cannot work, so it is not ready.
	failQueue.Store(true)
	resp, err = http.Get("http://127.0.0.1:8083/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz status without codeQ=%d", resp.StatusCode)
	}
}
