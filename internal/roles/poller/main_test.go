package poller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// fakeCadenceClient is the Cadence frontend of the poller's tests: each
// method calls the function a test set for it, with the task token as a
// string, and does nothing without one.
type fakeCadenceClient struct {
	pollFn      func(context.Context, string, string, string) (*cadence.ActivityTask, error)
	completedFn func(context.Context, string, []byte) error
	failedFn    func(context.Context, string, string, []byte) error
	canceledFn  func(context.Context, string, []byte) error
	// pollDecisionFn / respondDecisionFn / failDecisionFn extend the fake
	// for the DecisionTask path. Tests that don't exercise workflow
	// bindings leave them nil; the methods then return a benign zero
	// (PollDecisionTask returns ctx.Err so the caller's retry/backoff
	// doesn't busy-loop in a parked test).
	pollDecisionFn    func(context.Context, string, string, string) (*cadence.DecisionTask, error)
	respondDecisionFn func(context.Context, []byte, []cadence.Decision) error
	failDecisionFn    func(context.Context, []byte, []byte) error
	// queryResultsFn gets the answers to the queries of a decision task
	// that RespondDecisionTaskCompleted carries, before respondDecisionFn
	// gets its decisions; respondQueryFn gets the answer to a query task.
	queryResultsFn func([]byte, map[string]cadence.QueryResult)
	respondQueryFn func(context.Context, []byte, cadence.QueryResult) error
}

var _ cadence.Frontend = (*fakeCadenceClient)(nil)

func (f *fakeCadenceClient) PollActivityTask(ctx context.Context, req cadence.PollRequest) (*cadence.ActivityTask, error) {
	if f.pollFn != nil {
		return f.pollFn(ctx, req.Domain, req.Tasklist, req.Identity)
	}
	return nil, ctx.Err()
}

func (f *fakeCadenceClient) RespondActivityCompleted(ctx context.Context, taskToken, payload []byte) error {
	if f.completedFn != nil {
		return f.completedFn(ctx, string(taskToken), payload)
	}
	return nil
}

func (f *fakeCadenceClient) RespondActivityFailed(ctx context.Context, taskToken []byte, reason string, details []byte) error {
	if f.failedFn != nil {
		return f.failedFn(ctx, string(taskToken), reason, details)
	}
	return nil
}

func (f *fakeCadenceClient) RespondActivityCanceled(ctx context.Context, taskToken, details []byte) error {
	if f.canceledFn != nil {
		return f.canceledFn(ctx, string(taskToken), details)
	}
	return nil
}

// RecordActivityTaskHeartbeat is not the poller's: functions record their
// heartbeats through the invoker.
func (f *fakeCadenceClient) RecordActivityTaskHeartbeat(context.Context, []byte, []byte) (bool, error) {
	return false, errors.New("the poller records no heartbeat")
}

func (f *fakeCadenceClient) PollDecisionTask(ctx context.Context, req cadence.PollRequest) (*cadence.DecisionTask, error) {
	if f.pollDecisionFn != nil {
		return f.pollDecisionFn(ctx, req.Domain, req.Tasklist, req.Identity)
	}
	return nil, ctx.Err()
}

func (f *fakeCadenceClient) RespondDecisionTaskCompleted(ctx context.Context, taskToken []byte, decisions []cadence.Decision, queryResults map[string]cadence.QueryResult) error {
	if f.queryResultsFn != nil {
		f.queryResultsFn(taskToken, queryResults)
	}
	if f.respondDecisionFn != nil {
		return f.respondDecisionFn(ctx, taskToken, decisions)
	}
	return nil
}

func (f *fakeCadenceClient) RespondQueryTaskCompleted(ctx context.Context, taskToken []byte, result cadence.QueryResult) error {
	if f.respondQueryFn != nil {
		return f.respondQueryFn(ctx, taskToken, result)
	}
	return nil
}

func (f *fakeCadenceClient) RespondDecisionTaskFailed(ctx context.Context, taskToken, details []byte) error {
	if f.failDecisionFn != nil {
		return f.failDecisionFn(ctx, taskToken, details)
	}
	return nil
}

// anyPort is the address of a poller of the tests: a loopback port the
// system picks, which no other test and nothing else on the machine has.
const anyPort = "127.0.0.1:0"

// testDomains are the Cadence domains of the tenants of the tests: t1 owns
// d1, the domain of their bindings.
var testDomains = domain.CadenceDomains{"t1": {"d1"}}

// testDeps are the dependencies of a poller of the tests: no invoker, and the
// domains of testDomains.
func testDeps(store *testutil.FakePersistence, broker *testutil.FakeMessaging, client cadence.Frontend) roles.Deps {
	cfg := config.Config{}
	cfg.CSCadencePoller.HTTP.Addr = anyPort
	cfg.CSCadencePoller.RefreshSeconds = 1
	cfg.CSCadencePoller.Heartbeat.MaxPerSecond = 2
	cfg.CSCadencePoller.Limits.MaxInflightTasksDefault = 4
	return roles.Deps{Config: cfg, Store: store, Broker: broker, Cadence: client, CadenceDomains: testDomains}
}

// newTestPoller builds a poller of testDeps. A test whose activity reaches a
// function sets p.invoker to an invoke.Func of its own.
func newTestPoller(store *testutil.FakePersistence, broker *testutil.FakeMessaging, client cadence.Frontend) *poller {
	return newPoller(testDeps(store, broker, client), observability.NewLoggerWithWriter("test", io.Discard))
}

// receive returns the next value of ch, or fails the test when none comes.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// failureDetails decodes what RespondActivityFailed got as the details of a
// failed function: the invocation's error as JSON.
func failureDetails(t *testing.T, details []byte) domain.InvocationError {
	t.Helper()
	var out domain.InvocationError
	if err := json.Unmarshal(details, &out); err != nil {
		t.Fatalf("failure details %q are not an invocation error: %v", details, err)
	}
	return out
}

func TestHelpers(t *testing.T) {
	b := domain.WorkerBinding{Tenant: "t1", Namespace: "n1", Name: "w1"}
	if got := bindingKey(b); got != "t1:n1:w1" {
		t.Fatalf("bindingKey=%q", got)
	}
	if hashToken([]byte("abc")) == hashToken([]byte("abd")) {
		t.Fatal("hashToken should differ for different tokens")
	}
	if max(5, 2) != 5 || max(1, 9) != 9 {
		t.Fatalf("max helper failed")
	}
}

func TestRefreshBindingsStartsAndStopsWorkers(t *testing.T) {
	var stopped bool
	store := &testutil.FakePersistence{
		ListAllWorkerBindingsFn: func(context.Context) ([]domain.WorkerBinding, error) {
			binding := domain.WorkerBinding{
				Tenant:    "t1",
				Namespace: "n1",
				Name:      "w-new",
				Domain:    "d1",
				Enabled:   true,
			}
			binding.Pollers.Activity = 1
			binding.Limits.MaxInflightTasks = 1
			return []domain.WorkerBinding{
				binding,
			}, nil
		},
	}
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	p.running["t1:n1:w-old"] = &runningBinding{cancel: func() { stopped = true }, sem: make(chan struct{}, 1)}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.refreshBindings(ctx); err != nil {
		t.Fatalf("refreshBindings failed: %v", err)
	}
	if !stopped {
		t.Fatal("expected stale worker binding to be stopped")
	}
	if _, ok := p.running["t1:n1:w-new"]; !ok {
		t.Fatal("expected new binding to be started")
	}
}

func TestPollLoopMappingNotFoundAndSuccess(t *testing.T) {
	t.Run("mapping-not-found", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var failedReason string
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				cancel()
				return &cadence.ActivityTask{TaskToken: []byte("tok1"), ActivityType: "A"}, nil
			},
			failedFn: func(ctx context.Context, taskToken, reason string, details []byte) error {
				_ = ctx
				_ = taskToken
				_ = details
				failedReason = reason
				return nil
			},
		}
		p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			ActivityMap: map[string]domain.Ref{},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		if failedReason != "mapping_not_found" {
			t.Fatalf("unexpected failure reason: %q", failedReason)
		}
	})

	t.Run("success-path", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
				return 5, nil
			},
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
		completed := make(chan string, 1)
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				return &cadence.ActivityTask{
					TaskToken:    []byte("tok2"),
					Domain:       "d",
					Tasklist:     "tl",
					WorkflowID:   "wf",
					RunID:        "run",
					ActivityID:   "act",
					ActivityType: "TypeA",
					Attempt:      1,
				}, nil
			},
			completedFn: func(_ context.Context, taskToken string, _ []byte) error {
				completed <- taskToken
				return nil
			},
		}
		p := newTestPoller(store, &testutil.FakeMessaging{}, client)
		// The function runs until the test has looked at the poller.
		invoked := make(chan domain.InvocationRequest, 1)
		release := make(chan struct{})
		p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
			invoked <- req
			cancel()
			<-release
			return domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: 200}}, nil
		})
		b := domain.WorkerBinding{
			Tenant:    "t1",
			Namespace: "n1",
			Name:      "w1",
			ActivityMap: map[string]domain.Ref{
				"TypeA": {Function: "fn1", Alias: "prod"},
			},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)

		req := receive(t, invoked, "the invocation")
		if req.Ref.Version != 5 {
			t.Fatalf("expected resolved version 5, got %+v", req.Ref)
		}
		remembered := p.activities.count()
		if remembered != 1 || len(sem) != 1 {
			t.Fatalf("while the function runs: %d activation map entries, %d slots held, want 1 and 1", remembered, len(sem))
		}
		close(release)
		if token := receive(t, completed, "the completion"); token != "tok2" {
			t.Fatalf("completed token = %q, want tok2", token)
		}
	})
}

func TestCompleteActivitiesAndHeartbeats(t *testing.T) {
	t.Run("complete-activities", func(t *testing.T) {
		var completedToken, failedReason string

		client := &fakeCadenceClient{
			completedFn: func(ctx context.Context, taskToken string, payload []byte) error {
				_ = ctx
				completedToken = taskToken
				if !json.Valid(payload) {
					t.Fatalf("completed payload should be the response in JSON, got %q", payload)
				}
				return nil
			},
			failedFn: func(ctx context.Context, taskToken, reason string, details []byte) error {
				_ = ctx
				_ = taskToken
				_ = details
				failedReason = reason
				return nil
			},
		}
		p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
		sem := make(chan struct{}, 2)
		sem <- struct{}{}
		sem <- struct{}{}
		p.activities.add("act-success", taskInfo{TaskToken: []byte("tok_success"), Semaphore: sem})
		p.activities.add("act-failed", taskInfo{TaskToken: []byte("tok_failed"), Semaphore: sem})

		for _, res := range []domain.InvocationResult{
			{ActivationID: "act-success", Status: "success", Result: &domain.FunctionResponse{StatusCode: 200, Body: "ok"}},
			{ActivationID: "act-failed", Status: "timeout", Error: &domain.InvocationError{Message: "timed out"}},
			{ActivationID: "act-unknown", Status: "success"},
		} {
			if err := p.completeActivity(context.Background(), res); err != nil {
				t.Fatalf("completeActivity(%s): %v", res.ActivationID, err)
			}
		}
		if len(sem) != 0 || p.activities.count() != 0 {
			t.Fatalf("slots held = %d, activities remembered = %d, want none", len(sem), p.activities.count())
		}
		if completedToken != "tok_success" {
			t.Fatalf("expected completed token tok_success, got %q", completedToken)
		}
		if failedReason != "timeout" {
			t.Fatalf("expected timeout reason, got %q", failedReason)
		}
	})
}

func TestRefreshBindingsError(t *testing.T) {
	p := newTestPoller(&testutil.FakePersistence{
		ListAllWorkerBindingsFn: func(context.Context) ([]domain.WorkerBinding, error) {
			return nil, errors.New("store down")
		},
	}, &testutil.FakeMessaging{}, &fakeCadenceClient{})

	if err := p.refreshBindings(context.Background()); err == nil {
		t.Fatal("expected refreshBindings error")
	}
}

// freeAddr returns a loopback address with a port nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// The poller listens where cs_cadence_poller.http.addr says, and on no
// other address: with that address taken it cannot serve, and says so.
func TestServeHTTPReturnsWhenPortInUse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	p := newTestPoller(&testutil.FakePersistence{
		PingFn: func(context.Context) error { return nil },
	}, &testutil.FakeMessaging{}, &fakeCadenceClient{})
	p.cfg.CSCadencePoller.HTTP.Addr = ln.Addr().String()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- p.serveHTTP(ctx) }()
	select {
	case err := <-served:
		if err == nil {
			t.Fatal("serveHTTP reported no error with its address taken")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("serveHTTP serves somewhere, though its address, %s, is taken", ln.Addr())
	}
}

func TestRefreshLoopStopsOnContextDone(t *testing.T) {
	var calls int
	p := newTestPoller(&testutil.FakePersistence{
		ListAllWorkerBindingsFn: func(context.Context) ([]domain.WorkerBinding, error) {
			calls++
			return nil, errors.New("boom")
		},
	}, &testutil.FakeMessaging{}, &fakeCadenceClient{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.refreshLoop(ctx)
	if calls == 0 {
		t.Fatal("expected at least one refresh attempt")
	}
}

func TestPollLoopErrorBranches(t *testing.T) {
	t.Run("cadence poll errors release semaphore and exit on canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var polls int
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				_ = domain
				_ = tasklist
				_ = workerID
				polls++
				cancel()
				return nil, errors.New("cadence unavailable")
			},
		}
		p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			Domain:      "d1",
			Tasklist:    "tl1",
			WorkerID:    "wid1",
			ActivityMap: map[string]domain.Ref{"TypeA": {Function: "fn1", Alias: "prod"}},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		if polls == 0 {
			t.Fatal("expected cadence poll attempt")
		}
		if len(sem) != 0 {
			t.Fatalf("semaphore should be released, len=%d", len(sem))
		}
	})

	t.Run("empty task token is skipped", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				_ = ctx
				_ = domain
				_ = tasklist
				_ = workerID
				cancel()
				return &cadence.ActivityTask{}, nil
			},
		}
		p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			Domain:      "d1",
			Tasklist:    "tl1",
			WorkerID:    "wid1",
			ActivityMap: map[string]domain.Ref{"TypeA": {Function: "fn1", Alias: "prod"}},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		if len(sem) != 0 {
			t.Fatalf("semaphore should be released after empty-task branch, len=%d", len(sem))
		}
	})

	t.Run("resolve version failure responds with resolve_version_failed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var reason string
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				_ = ctx
				_ = domain
				_ = tasklist
				_ = workerID
				return &cadence.ActivityTask{TaskToken: []byte("tok1"), ActivityType: "TypeA"}, nil
			},
			failedFn: func(ctx context.Context, taskToken, gotReason string, details []byte) error {
				_ = ctx
				_ = taskToken
				_ = details
				reason = gotReason
				cancel()
				return nil
			},
		}
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
				return 0, errors.New("resolve failed")
			},
		}
		p := newTestPoller(store, &testutil.FakeMessaging{}, client)
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			Domain:      "d1",
			Tasklist:    "tl1",
			WorkerID:    "wid1",
			ActivityMap: map[string]domain.Ref{"TypeA": {Function: "fn1", Alias: "prod"}},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		if reason != "resolve_version_failed" {
			t.Fatalf("expected reason resolve_version_failed, got %q", reason)
		}
	})

	t.Run("missing version responds with version_not_found", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var reason string
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				_ = ctx
				_ = domain
				_ = tasklist
				_ = workerID
				return &cadence.ActivityTask{TaskToken: []byte("tok1"), ActivityType: "TypeA"}, nil
			},
			failedFn: func(ctx context.Context, taskToken, gotReason string, details []byte) error {
				_ = ctx
				_ = taskToken
				_ = details
				reason = gotReason
				cancel()
				return nil
			},
		}
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
				return 7, nil
			},
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{}, errors.New("version missing")
			},
		}
		p := newTestPoller(store, &testutil.FakeMessaging{}, client)
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			Domain:      "d1",
			Tasklist:    "tl1",
			WorkerID:    "wid1",
			ActivityMap: map[string]domain.Ref{"TypeA": {Function: "fn1", Alias: "prod"}},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		if reason != "version_not_found" {
			t.Fatalf("expected reason version_not_found, got %q", reason)
		}
	})

	t.Run("role mismatch responds with role_missing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var reason string
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				_ = ctx
				_ = domain
				_ = tasklist
				_ = workerID
				return &cadence.ActivityTask{TaskToken: []byte("tok1"), ActivityType: "TypeA"}, nil
			},
			failedFn: func(ctx context.Context, taskToken, gotReason string, details []byte) error {
				_ = ctx
				_ = taskToken
				_ = details
				reason = gotReason
				cancel()
				return nil
			},
		}
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
				return 7, nil
			},
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{
					Config: domain.VersionConfig{
						Authz: domain.VersionAuthz{
							InvokeCadenceRoles: []string{"role:not-cadence"},
						},
					},
				}, nil
			},
		}
		p := newTestPoller(store, &testutil.FakeMessaging{}, client)
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			Domain:      "d1",
			Tasklist:    "tl1",
			WorkerID:    "wid1",
			ActivityMap: map[string]domain.Ref{"TypeA": {Function: "fn1", Alias: "prod"}},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		if reason != "role_missing" {
			t.Fatalf("expected reason role_missing, got %q", reason)
		}
	})

	t.Run("an invocation that cannot run fails the activity as InvokeFailed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		type failure struct {
			token, reason string
			details       []byte
		}
		failed := make(chan failure, 1)
		var polled atomic.Bool
		client := &fakeCadenceClient{
			pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
				_ = domain
				_ = tasklist
				_ = workerID
				if polled.Swap(true) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return &cadence.ActivityTask{TaskToken: []byte("tok1"), ActivityType: "TypeA"}, nil
			},
			failedFn: func(ctx context.Context, taskToken, gotReason string, details []byte) error {
				_ = ctx
				failed <- failure{taskToken, gotReason, details}
				cancel()
				return nil
			},
			completedFn: func(context.Context, string, []byte) error {
				t.Error("an activity whose function did not run was completed")
				return nil
			},
		}
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
				return 9, nil
			},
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
		p := newTestPoller(store, &testutil.FakeMessaging{}, client)
		p.invoker = invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
			return domain.InvocationResult{}, cserrors.New(cserrors.CSInvokerUnavailable, "no invoker answers")
		})
		b := domain.WorkerBinding{
			Tenant:      "t1",
			Namespace:   "n1",
			Name:        "w1",
			Domain:      "d1",
			Tasklist:    "tl1",
			WorkerID:    "wid1",
			ActivityMap: map[string]domain.Ref{"TypeA": {Function: "fn1", Alias: "prod"}},
		}
		sem := make(chan struct{}, 1)
		p.pollLoop(ctx, b, sem)
		got := receive(t, failed, "the failure of the activity")
		if got.token != "tok1" || got.reason != "error" {
			t.Fatalf("cadence got the failure of %q with reason %q, want tok1 and error", got.token, got.reason)
		}
		if details := failureDetails(t, got.details); details.Type != "InvokeFailed" || !strings.Contains(details.Message, "no invoker answers") {
			t.Fatalf("failure details = %+v", details)
		}
	})
}

func TestConsumeHandlersWrapCadenceErrors(t *testing.T) {
	t.Run("completeActivity wraps completed callback errors", func(t *testing.T) {
		client := &fakeCadenceClient{
			completedFn: func(context.Context, string, []byte) error {
				return errors.New("cadence complete failed")
			},
		}
		p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
		sem := make(chan struct{}, 1)
		sem <- struct{}{}
		p.activities.add("act1", taskInfo{TaskToken: []byte("token1"), Semaphore: sem})

		handlerErr := p.completeActivity(context.Background(), domain.InvocationResult{
			ActivationID: "act1",
			Status:       "success",
			Result:       &domain.FunctionResponse{StatusCode: 200, Body: "ok"},
		})
		if handlerErr == nil {
			t.Fatal("expected wrapped completion error")
		}
		var csErr *cserrors.CSError
		if !errors.As(handlerErr, &csErr) || csErr.Code != cserrors.CSCadenceRespFailed {
			t.Fatalf("expected CSCadenceRespFailed, got %v", handlerErr)
		}
	})
}

// The poller serves its probes at the address of the configuration
// (cs_cadence_poller.http.addr).
func TestServeHTTPEndpoints(t *testing.T) {
	addr := freeAddr(t)
	var failPing, failQueue atomic.Bool
	broker := &testutil.FakeMessaging{PingFn: func(context.Context) error {
		if failQueue.Load() {
			return errors.New("codeQ down")
		}
		return nil
	}}
	p := newTestPoller(&testutil.FakePersistence{
		PingFn: func(context.Context) error {
			if failPing.Load() {
				return errors.New("down")
			}
			return nil
		},
	}, broker, &fakeCadenceClient{})
	p.cfg.Server.Metrics.Addr = ":9090"
	p.cfg.CSCadencePoller.HTTP.Addr = addr
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- p.serveHTTP(ctx) }()

	var (
		resp *http.Response
		err  error
	)
	for attempt := 0; attempt < 30; attempt++ {
		resp, err = http.Get("http://" + addr + "/healthz")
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

	// The configuration gives the metrics a listener of their own.
	resp, err = http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("metrics request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("metrics status=%d, want 404", resp.StatusCode)
	}

	failPing.Store(true)
	resp, err = http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz failure status=%d", resp.StatusCode)
	}

	failPing.Store(false)
	resp, err = http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz success status=%d", resp.StatusCode)
	}

	// A service without its queue cannot work, so it is not ready.
	failQueue.Store(true)
	resp, err = http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("readyz request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz status without codeQ=%d", resp.StatusCode)
	}

	// The role ends with its context, and frees the port.
	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serveHTTP ended with %v, want nil when its context ends", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serveHTTP did not return when its context ended")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the port is still taken after serveHTTP returned: %v", err)
	}
	_ = ln.Close()
}

func TestCadenceWorkerPollAndReturnFlow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var completedToken string
	var completedPayload []byte
	invoked := make(chan domain.InvocationRequest, 1)
	var taskReturned atomic.Bool

	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
			return 3, nil
		},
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
	// Nothing goes through the queue: the poller hands the invocation to the
	// invoker and reports what comes back.
	broker := &testutil.FakeMessaging{
		PublishInvocationFn: func(_ context.Context, req domain.InvocationRequest) error {
			t.Errorf("invocation %s of an activity was queued", req.RequestID)
			return nil
		},
	}
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, domain, tasklist, workerID string) (*cadence.ActivityTask, error) {
			_ = domain
			_ = tasklist
			_ = workerID
			if taskReturned.Load() {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			taskReturned.Store(true)
			return &cadence.ActivityTask{
				TaskToken:    []byte("token-flow"),
				Domain:       "payments",
				Tasklist:     "tl1",
				WorkflowID:   "wf1",
				RunID:        "run1",
				ActivityID:   "activity1",
				ActivityType: "SousInvokeActivity",
				Attempt:      1,
			}, nil
		},
		completedFn: func(ctx context.Context, taskToken string, payload []byte) error {
			_ = ctx
			completedToken, completedPayload = taskToken, payload
			cancel()
			return nil
		},
	}

	p := newTestPoller(store, broker, client)
	p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invoked <- req
		// The poller reports the result under the activation it asked for,
		// whatever the invoker calls it.
		return domain.InvocationResult{
			RequestID: req.RequestID,
			Status:    "success",
			Result:    &domain.FunctionResponse{StatusCode: 200, Body: "ok"},
		}, nil
	})
	binding := domain.WorkerBinding{
		Tenant:    "t1",
		Namespace: "n1",
		Name:      "worker1",
		Domain:    "payments",
		Tasklist:  "tl1",
		WorkerID:  "wid1",
		ActivityMap: map[string]domain.Ref{
			"SousInvokeActivity": {Function: "fn1", Alias: "prod"},
		},
	}
	sem := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.pollLoop(ctx, binding, sem)
	}()

	req := receive(t, invoked, "the invocation")

	<-done

	if completedToken != "token-flow" {
		t.Fatalf("expected completion token token-flow, got %q", completedToken)
	}
	// The response goes to Cadence as JSON bytes: gRPC carries bytes.
	raw := completedPayload
	var response domain.FunctionResponse
	if err := json.Unmarshal(raw, &response); err != nil || response.StatusCode != http.StatusOK || response.Body != "ok" {
		t.Fatalf("cadence got the result %s (%v), want the function's response", raw, err)
	}
	if req.Tenant != "t1" || req.Namespace != "n1" || req.Ref.Function != "fn1" || req.Ref.Alias != "prod" || req.Ref.Version != 3 {
		t.Fatalf("invocation = %+v", req)
	}
}

// Cadence waits for the outcome of an activity. The invocation says so with
// its trigger, which is what makes the invoker run it at once instead of
// treating it as queued work.
func TestPollLoopBuildsAnInvocationWhoseCallerWaits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &testutil.FakePersistence{
		ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) {
			return 4, nil
		},
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{
				Config: domain.VersionConfig{
					TimeoutMS: 30_000,
					Authz:     domain.VersionAuthz{InvokeCadenceRoles: []string{"role:cadence"}},
				},
			}, nil
		},
	}
	var polled atomic.Bool
	client := &fakeCadenceClient{
		pollFn: func(ctx context.Context, _, _, _ string) (*cadence.ActivityTask, error) {
			if polled.Swap(true) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &cadence.ActivityTask{
				TaskToken:    []byte("token-waits"),
				Domain:       "payments",
				Tasklist:     "tl1",
				WorkflowID:   "wf1",
				RunID:        "run1",
				ActivityID:   "activity1",
				ActivityType: "Charge",
				Attempt:      2,
				Input:        []byte("h"),
			}, nil
		},
	}
	p := newTestPoller(store, &testutil.FakeMessaging{}, client)
	invoked := make(chan domain.InvocationRequest, 1)
	p.invoker = invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		invoked <- req
		cancel()
		return domain.InvocationResult{Status: "success"}, nil
	})
	binding := domain.WorkerBinding{
		Tenant:      "t1",
		Namespace:   "n1",
		Name:        "worker1",
		ActivityMap: map[string]domain.Ref{"Charge": {Function: "fn1", Alias: "prod"}},
	}
	before := time.Now()
	p.pollLoop(ctx, binding, make(chan struct{}, 1))

	req := receive(t, invoked, "the invocation")
	if req.Trigger.Type != "cadence" || !req.CallerWaits() {
		t.Fatalf("trigger = %+v, caller waits = %v; want a cadence trigger whose caller waits", req.Trigger, req.CallerWaits())
	}
	for key, want := range map[string]any{
		"domain": "payments", "tasklist": "tl1", "workflowId": "wf1", "runId": "run1",
		"activityId": "activity1", "activityType": "Charge", "attempt": 2,
	} {
		if got := req.Trigger.Source[key]; got != want {
			t.Errorf("trigger source %s = %v, want %v", key, got, want)
		}
	}
	if req.ActivationID == "" || req.RequestID == "" || req.Tenant != "t1" || req.Namespace != "n1" {
		t.Fatalf("invocation = %+v", req)
	}
	if req.Ref != (domain.Ref{Function: "fn1", Alias: "prod", Version: 4}) {
		t.Fatalf("ref = %+v", req.Ref)
	}
	if !domain.IntersectsRoles([]string{"role:cadence"}, req.Principal) {
		t.Fatalf("principal = %+v, want one with the cadence role", req.Principal)
	}
	// The function's own timeout bounds the wait.
	if deadline := time.UnixMilli(req.DeadlineMS); deadline.Before(before.Add(29*time.Second)) || deadline.After(time.Now().Add(30*time.Second)) {
		t.Fatalf("deadline = %v, want 30 s after the task was taken", deadline)
	}
}

func TestPollLoopRetriesAfterPollErrorWithBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var polls int32
	client := &fakeCadenceClient{
		pollFn: func(context.Context, string, string, string) (*cadence.ActivityTask, error) {
			call := atomic.AddInt32(&polls, 1)
			if call == 1 {
				return nil, errors.New("temporary cadence failure")
			}
			cancel()
			return &cadence.ActivityTask{}, nil
		},
	}
	p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
	binding := domain.WorkerBinding{
		Tenant:      "t1",
		Namespace:   "n1",
		Name:        "worker1",
		Domain:      "d1",
		Tasklist:    "tl1",
		WorkerID:    "wid1",
		ActivityMap: map[string]domain.Ref{"A": {Function: "fn1", Alias: "prod"}},
	}
	sem := make(chan struct{}, 1)

	start := time.Now()
	p.pollLoop(ctx, binding, sem)
	elapsed := time.Since(start)

	if atomic.LoadInt32(&polls) < 2 {
		t.Fatalf("expected poll retry after first error, polls=%d", polls)
	}
	if elapsed < 180*time.Millisecond {
		t.Fatalf("expected backoff delay near 200ms, elapsed=%s", elapsed)
	}
}

// An invocation that could not run must not hold its slot forever: the
// activity is failed, which Cadence retries by its own policy. Removing the
// binding does not abandon an activity already accepted.
func TestAwaitResultFailsAnActivityThatCouldNotRun(t *testing.T) {
	var token, reason string
	var details []byte
	client := &fakeCadenceClient{
		failedFn: func(_ context.Context, tk, r string, d []byte) error {
			token, reason, details = tk, r, d
			return nil
		},
		completedFn: func(context.Context, string, []byte) error {
			t.Error("an activity whose function did not run was completed")
			return nil
		},
	}
	p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
	var asked []domain.InvocationRequest
	p.invoker = invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		if err := ctx.Err(); err != nil {
			t.Errorf("the invocation was cancelled with the binding: %v", err)
		}
		asked = append(asked, req)
		return domain.InvocationResult{}, cserrors.New(cserrors.CSConcurrencyLimit, "the invoker is at its limit")
	})
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	p.activities.add("act1", taskInfo{TaskToken: []byte("token1"), Semaphore: sem})
	bindingCtx, remove := context.WithCancel(context.Background())
	remove()
	inv := domain.InvocationRequest{ActivationID: "act1", RequestID: "req1", Trigger: domain.Trigger{Type: "cadence"}, DeadlineMS: time.Now().UnixMilli()}
	p.awaitResult(bindingCtx, inv)

	if len(asked) != 1 || asked[0].ActivationID != "act1" || asked[0].RequestID != "req1" || !asked[0].CallerWaits() {
		t.Fatalf("the invoker was asked for %+v, want the invocation once", asked)
	}
	if token != "token1" || reason != "error" || len(sem) != 0 || p.activities.count() != 0 {
		t.Fatalf("token = %q, reason = %q, slots held = %d, activities remembered = %d", token, reason, len(sem), p.activities.count())
	}
	if got := failureDetails(t, details); got.Type != "InvokeFailed" || !strings.Contains(got.Message, "the invoker is at its limit") {
		t.Fatalf("failure details = %+v", got)
	}
}

// The result of the invoker reaches Cadence exactly as an awaited result
// did: a success completes the activity, any other status fails it.
func TestAwaitResultReportsTheInvokersResult(t *testing.T) {
	for name, tc := range map[string]struct {
		result     domain.InvocationResult
		wantReason string // "" for a completed activity
	}{
		"success": {domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: 201, Body: "done"}}, ""},
		"error":   {domain.InvocationResult{Status: "error", Error: &domain.InvocationError{Type: "TypeError", Message: "x is not a function"}}, "error"},
		"timeout": {domain.InvocationResult{Status: "timeout", Error: &domain.InvocationError{Type: "Timeout", Message: "too slow"}}, "timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			var completed, failed []byte
			var reason string
			client := &fakeCadenceClient{
				completedFn: func(_ context.Context, token string, payload []byte) error {
					if token != "token1" {
						t.Errorf("completed token = %q", token)
					}
					completed = payload
					return nil
				},
				failedFn: func(_ context.Context, token, r string, details []byte) error {
					if token != "token1" {
						t.Errorf("failed token = %q", token)
					}
					reason, failed = r, details
					return nil
				},
			}
			p := newTestPoller(&testutil.FakePersistence{}, &testutil.FakeMessaging{}, client)
			p.invoker = invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
				return tc.result, nil
			})
			sem := make(chan struct{}, 1)
			sem <- struct{}{}
			p.activities.add("act1", taskInfo{TaskToken: []byte("token1"), Semaphore: sem})
			p.awaitResult(context.Background(), domain.InvocationRequest{ActivationID: "act1", RequestID: "req1"})

			if len(sem) != 0 || p.activities.count() != 0 {
				t.Fatalf("slots held = %d, activities remembered = %d, want none", len(sem), p.activities.count())
			}
			if tc.wantReason == "" {
				var response domain.FunctionResponse
				err := json.Unmarshal(completed, &response)
				if err != nil || response.StatusCode != http.StatusCreated || response.Body != "done" || failed != nil {
					t.Fatalf("completed with %q (%v), failed with %q", completed, err, failed)
				}
				return
			}
			if completed != nil || reason != tc.wantReason {
				t.Fatalf("completed with %q, failed with reason %q, want reason %q", completed, reason, tc.wantReason)
			}
			if got := failureDetails(t, failed); got != *tc.result.Error {
				t.Fatalf("failure details = %+v, want %+v", got, *tc.result.Error)
			}
		})
	}
}
