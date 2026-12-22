package invoker

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// What the code of a user does is an outcome, never an error of the invoker.
func TestWhatUserCodeDoesIsAnOutcome(t *testing.T) {
	b := newBench(t, nil)
	run := func(name, script string, timeoutMS int, event map[string]any) domain.InvocationResult {
		t.Helper()
		b.publish(name, script, 1, timeoutMS)
		req := waiting(name, time.Duration(timeoutMS)*time.Millisecond)
		req.Event = event
		result, err := b.exec.Invoke(t.Context(), req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return result
	}
	if res := run("sum", `export default function(event) {
  const sum = Number(event.a || 0) + Number(event.b || 0)
  return { statusCode: 201, headers: {"content-type":"application/json"}, body: JSON.stringify({sum}) }
}`, 1000, map[string]any{"a": 2, "b": 5}); res.Status != "success" || res.Result == nil || res.Result.StatusCode != http.StatusCreated || !strings.Contains(res.Result.Body, `"sum":7`) {
		t.Fatalf("a function that adds = %+v", res)
	}
	// A key outside the prefixes of the manifest.
	if res := run("nosy", `export default function() { cs.kv.get("forbidden:key"); return { statusCode: 200, body: "ok" } }`, 1000, nil); res.Status != "error" || res.Error == nil || !strings.Contains(strings.ToLower(res.Error.Message), "kv prefix") {
		t.Fatalf("a function that reads another prefix = %+v (%+v)", res, res.Error)
	}
	if res := run("broken", `export default function() {`, 1000, nil); res.Status != "error" || res.Error == nil || !strings.Contains(strings.ToLower(res.Error.Message), "syntax") {
		t.Fatalf("code that does not parse = %+v (%+v)", res, res.Error)
	}
	if res := run("endless", `export default function() { while (true) {} }`, 40, nil); res.Status != "timeout" || res.Error == nil || res.Error.Type != "Timeout" {
		t.Fatalf("a function that never returns = %+v (%+v)", res, res.Error)
	}
	// Every one of them left its record.
	if records := b.store.records.Load(); records != 4 {
		t.Fatalf("%d records for four invocations", records)
	}
}

// A result cut at the size limit says so in a header, and the log in its
// last line.
func TestATruncatedOutcomeIsMarked(t *testing.T) {
	b := newBench(t, nil)
	// The bench's runner keeps at most 1 MiB of log; this function writes two.
	b.publish("chatty", `export default function() {
  for (let i = 0; i < 20000; i++) { cs.log.info("line " + i + " " + "x".repeat(100)); }
  return { statusCode: 200, body: "done" }
}`, 1, 5000)
	req := waiting("chatty", 5*time.Second)
	result, err := b.exec.Invoke(t.Context(), req)
	if err != nil || result.Status != "success" || result.Result.Headers["X-CS-Truncated"] != "response" {
		t.Fatalf("Invoke = %+v (%v), headers %v", result, err, result.Result)
	}
	page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 1)
	if err != nil || !page.Truncated {
		t.Fatalf("the stored log is not marked as cut: %+v, %v", page, err)
	}
}

// Failures of what the invoker depends on reach the caller as errors with
// their own code: nothing is reported as an outcome of the function.
func TestFailuresOfStorageAreErrorsNotOutcomes(t *testing.T) {
	raw, sha := buildInvokerBundle(t)
	down := cserrors.New(cserrors.CSStorageUnavailable, "the storage does not answer")
	healthy := func() *testutil.FakePersistence {
		return &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{SHA256: sha, Config: domain.VersionConfig{TimeoutMS: 300, MaxConcurrency: 1}}, nil
			},
			GetBundleFn:          func(context.Context, string, string, string, string) ([]byte, error) { return raw, nil },
			StartActivationFn:    func(context.Context, domain.Activation, time.Duration) (bool, error) { return true, nil },
			CompleteActivationFn: func(context.Context, domain.Activation, time.Duration) (bool, error) { return true, nil },
		}
	}
	for name, tc := range map[string]struct {
		breakIt func(*testutil.FakePersistence)
		queued  bool
		want    cserrors.Code
	}{
		"the record of the activation cannot be read": {func(s *testutil.FakePersistence) {
			s.IsActivationTerminalFn = func(context.Context, string, string) (bool, domain.Activation, error) {
				return false, domain.Activation{}, down
			}
		}, false, cserrors.CSStorageUnavailable},
		"the alias cannot be read": {func(s *testutil.FakePersistence) {
			s.ResolveVersionFn = func(context.Context, string, string, string, string, int64) (int64, error) { return 0, down }
		}, false, cserrors.CSStorageUnavailable},
		"the version cannot be read": {func(s *testutil.FakePersistence) {
			s.GetVersionFn = func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{}, down
			}
		}, false, cserrors.CSStorageUnavailable},
		"the bundle cannot be read": {func(s *testutil.FakePersistence) {
			s.GetBundleFn = func(context.Context, string, string, string, string) ([]byte, error) { return nil, down }
		}, false, cserrors.CSStorageUnavailable},
		"queued work cannot be recorded at its start": {func(s *testutil.FakePersistence) {
			s.StartActivationFn = func(context.Context, domain.Activation, time.Duration) (bool, error) { return false, down }
		}, true, cserrors.CSStorageUnavailable},
		"the final state of queued work cannot be written": {func(s *testutil.FakePersistence) {
			s.CompleteActivationFn = func(context.Context, domain.Activation, time.Duration) (bool, error) { return false, down }
		}, true, cserrors.CSStorageUnavailable},
		// Somebody else finished the same activation meanwhile.
		"the final state of queued work was written by another": {func(s *testutil.FakePersistence) {
			s.CompleteActivationFn = func(context.Context, domain.Activation, time.Duration) (bool, error) { return false, nil }
		}, true, cserrors.CSStorageCASFailed},
		"the log of queued work cannot be written": {func(s *testutil.FakePersistence) {
			s.SaveActivationLogsFn = func(context.Context, domain.Activation, []string, time.Duration) error { return down }
		}, true, cserrors.CSStorageUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			store := healthy()
			tc.breakIt(store)
			e := newTestInvoker(store, &testutil.FakeMessaging{})
			req := waiting("fn", time.Second)
			if tc.queued {
				req = queued("fn")
			}
			result, err := e.Invoke(t.Context(), req)
			if codeOf(err) != tc.want || result.Status != "" {
				t.Fatalf("Invoke = %+v, %v; want the error %s and no outcome", result, err, tc.want)
			}
			if e.gate.Running() != 0 {
				t.Fatal("the failed invocation kept its place")
			}
		})
	}
}

// Queued work that waits for a place gives up when its consumer is stopped.
func TestQueuedWorkWaitingForAPlaceCanBeStopped(t *testing.T) {
	e := newTestInvoker(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	e.gate = invocation.NewGate(1, nil)
	if _, err := e.gate.AdmitCaller("another"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := e.Invoke(ctx, queued("fn")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Invoke at a full invoker = %v", err)
	}
}

// The functions of one tenant reach only that tenant's keys and queues.
func TestRuntimeAdaptersKeepTheTenant(t *testing.T) {
	var calls []string
	store := &testutil.FakePersistence{
		KVSetFn: func(_ context.Context, tenant, key, value string, ttl time.Duration) error {
			calls = append(calls, "set "+tenant+" "+key+" "+value+" "+ttl.String())
			return nil
		},
		KVGetFn: func(_ context.Context, tenant, key string) (string, error) {
			calls = append(calls, "get "+tenant+" "+key)
			return "v1", nil
		},
		KVDelFn: func(_ context.Context, tenant, key string) error {
			calls = append(calls, "del "+tenant+" "+key)
			return nil
		},
	}
	kv := runtimeKV{store: store}
	if err := kv.Set(t.Context(), "t1", "k1", "v1", 30); err != nil {
		t.Fatal(err)
	}
	if got, err := kv.Get(t.Context(), "t1", "k1"); err != nil || got != "v1" {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if err := kv.Del(t.Context(), "t1", "k1"); err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, "; ") != "set t1 k1 v1 30s; get t1 k1; del t1 k1" {
		t.Fatalf("the storage was asked: %v", calls)
	}

	var publishedTenant string
	pub := runtimePublisher{broker: &testutil.FakeMessaging{PublishFn: func(_ context.Context, _, tenant, _ string, _ any) error {
		publishedTenant = tenant
		return nil
	}}}
	// The tenant is the one of the invocation; a "tenant" the function writes
	// into its message changes nothing.
	if err := pub.Publish(t.Context(), "t_invoker", "jobs", map[string]any{"tenant": "t1"}); err != nil || publishedTenant != "t_invoker" {
		t.Fatalf("Publish = %v as tenant %q", err, publishedTenant)
	}
	if err := pub.Publish(t.Context(), "", "jobs", map[string]any{}); err == nil {
		t.Fatal("a message without a tenant was published")
	}
}

// The role serves its health, its metrics and the internal endpoint, which
// refuses whoever shows no token of the installation. It is ready when it
// reaches the storage: the calls whose callers wait come to it through its
// Service and do not touch the queue, so an outage of the queue, which its
// consumers wait out on their own, does not take it out of the Service.
func TestTheRoleServesItsEndpoints(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	listener := httptest.NewServer(nil)
	addr := listener.Listener.Addr().String()
	listener.Close()

	var storage atomic.Pointer[error]
	down := errors.New("the storage is down")
	storage.Store(&down)
	store := &testutil.FakePersistence{PingFn: func(context.Context) error { return *storage.Load() }}
	broker := &testutil.FakeMessaging{PingFn: func(context.Context) error { return errors.New("the queue is down") }}
	e := newTestInvoker(store, broker)
	e.cfg.CSInvokerPool.HTTP.Addr = addr
	e.cfg.CSInvokerPool.Workers.Threads = 1
	e.installation = installation
	e.logger = observability.NewLoggerWithWriter("test", io.Discard)
	e.metrics = observability.NewMetrics()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()

	get := func(path string) (int, string) {
		t.Helper()
		var lastErr error
		for range 100 {
			resp, err := http.Get("http://" + addr + path)
			if err != nil {
				lastErr = err
				time.Sleep(10 * time.Millisecond)
				continue
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, string(raw)
		}
		t.Fatalf("GET %s: %v", path, lastErr)
		return 0, ""
	}
	if status, body := get("/healthz"); status != http.StatusOK || body != "ok" {
		t.Fatalf("/healthz = %d %q", status, body)
	}
	if status, body := get("/readyz"); status != http.StatusServiceUnavailable || !strings.Contains(body, "the storage is down") {
		t.Fatalf("/readyz with the storage down = %d %q", status, body)
	}
	var up error
	storage.Store(&up)
	if status, body := get("/readyz"); status != http.StatusOK {
		t.Fatalf("/readyz with the queue down = %d %q", status, body)
	}
	if status, _ := get("/metrics"); status != http.StatusOK {
		t.Fatalf("/metrics = %d", status)
	}
	resp, err := http.Post("http://"+addr+invoke.Path, "application/json", strings.NewReader(`{}`))
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("the internal endpoint without a token = %v, %v", resp, err)
	}
	resp.Body.Close()

	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the role ended with %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the role did not stop")
	}
}
