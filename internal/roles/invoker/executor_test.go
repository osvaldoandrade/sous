package invoker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

const testTenant = "acme-dev"

// countingStore is the real storage with a count of the calls an invocation
// makes, and a way to make its writes fail.
type countingStore struct {
	persistence.Provider
	starts, completes, records, logWrites, bundleReads atomic.Int64
	failWrites                                         atomic.Bool
	tamperBundle                                       atomic.Bool
	// liveWrites counts the writes of live logs, and failLive fails them.
	liveWrites atomic.Int64
	failLive   atomic.Bool
	// drops counts the removals of live lines that are done, and
	// failLiveStart fails the record that a live run started.
	drops         atomic.Int64
	failLiveStart atomic.Bool
	liveMu        sync.Mutex
	liveLines     map[string][]string
	// gate, when set, holds a read of gateKey until it is closed.
	gate chan struct{}
}

var errStorageDown = cserrors.New(cserrors.CSStorageUnavailable, "the storage does not answer")

func (s *countingStore) StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	s.starts.Add(1)
	if s.failWrites.Load() {
		return false, errStorageDown
	}
	return s.Provider.StartActivation(ctx, rec, ttl)
}

func (s *countingStore) CompleteActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	s.completes.Add(1)
	if s.failWrites.Load() {
		return false, errStorageDown
	}
	return s.Provider.CompleteActivation(ctx, rec, ttl)
}

func (s *countingStore) RecordActivation(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	s.records.Add(1)
	if s.failWrites.Load() {
		return errStorageDown
	}
	return s.Provider.RecordActivation(ctx, rec, logs, ttl)
}

func (s *countingStore) SaveActivationLogs(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	s.logWrites.Add(1)
	return s.Provider.SaveActivationLogs(ctx, rec, logs, ttl)
}

func (s *countingStore) GetBundle(ctx context.Context, tenant, namespace, function, sha256 string) ([]byte, error) {
	s.bundleReads.Add(1)
	raw, err := s.Provider.GetBundle(ctx, tenant, namespace, function, sha256)
	if err == nil && s.tamperBundle.Load() {
		raw = append([]byte("x"), raw...)
	}
	return raw, err
}

// bench is an Executor on the real storage driver, with the functions a test
// publishes.
type bench struct {
	t      *testing.T
	store  *countingStore
	broker *testutil.FakeMessaging
	exec   *Executor
	// shares are the places of each tenant in the executor.
	shares *invocation.TenantShares
	// dead holds the dead letters the executor published, by message ID.
	mu   sync.Mutex
	dead map[string]domain.DLQEnvelope
	// gateOnce opens the gate of the store once (openGate).
	gateOnce sync.Once
}

func newBench(t *testing.T, change func(*config.Config)) *bench {
	t.Helper()
	b := &bench{t: t, store: &countingStore{Provider: newStorage(t)}, dead: map[string]domain.DLQEnvelope{}}
	b.broker = &testutil.FakeMessaging{PublishDLQInvokeFn: func(_ context.Context, _, _, id string, body any) error {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.dead[id] = body.(domain.DLQEnvelope)
		return nil
	}}
	cfg := config.Config{}
	cfg.CSControl.Limits.ActTTLSeconds = 3600
	cfg.CSInvokerPool.Workers.MaxInflight = 8
	cfg.CSInvokerPool.Cache.BundlesMax = 16
	cfg.CSInvokerPool.Cache.BytesMax = 1 << 20
	cfg.CSInvokerPool.Retry.BaseMs = 2000
	cfg.CSInvokerPool.Retry.MaxMs = 60_000
	cfg.CSInvokerPool.Retry.RetryableErrors = []string{"Exception"}
	if change != nil {
		change(&cfg)
	}
	b.exec = &Executor{
		cfg:                cfg,
		store:              b.store,
		broker:             b.broker,
		secretsProvider:    secretsmemory.New(nil),
		logger:             observability.NewLoggerWithWriter("test", io.Discard),
		samplers:           newSamplerCache(),
		clock:              time.Now,
		bundles:            newBundleCache(cfg.CSInvokerPool.Cache.BundlesMax, cfg.CSInvokerPool.Cache.BytesMax),
		retryMetrics:       &retryMetrics{},
		defaultRetryPolicy: defaultRetryPolicyFromConfig(cfg),
	}
	b.shareTenants(4)
	wiring := runtime.Wiring{KV: hostservices.NewKV(b.store), CodeQ: hostservices.NewPublisher(b.broker, config.Config{}), MaxResultBytes: 256 * 1024, MaxErrorBytes: 64 * 1024, MaxLogBytes: 1024 * 1024}
	b.exec.runner = runtime.New(wiring, testRuntimes(wiring))
	return b
}

// publish stores a function as version 1 behind the alias "prod".
func (b *bench) publish(name, script string, maxConcurrency, timeoutMS int) {
	b.t.Helper()
	manifest := defaultInvokerManifest()
	manifest.Limits.TimeoutMS = timeoutMS
	raw, sha := buildInvokerBundleWithManifest(b.t, manifest, script)
	b.createFunction(testTenant, name)
	err := b.store.PublishVersion(context.Background(), persistence.Publication{
		Tenant: testTenant, Namespace: "default", Function: name, DraftID: "d-" + name, Alias: "prod", Bundle: raw,
		Version: domain.Version{Version: 1, SHA256: sha, Config: domain.VersionConfig{
			TimeoutMS: timeoutMS, MaxConcurrency: maxConcurrency,
			Authz: domain.VersionAuthz{InvokeScheduleRoles: []string{"role:worker"}},
		}},
	})
	if err != nil {
		b.t.Fatal(err)
	}
}

// counting is a function that counts its runs in the tenant's KV, fails the
// first `fails` of them and answers "run <n>" afterwards.
func counting(key string, fails int) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  const n = (cs.kv.get(%q) || 0) + 1;
  cs.kv.set(%q, n);
  cs.log.info("run " + n);
  if (n <= %d) throw new Error("boom " + n);
  return { statusCode: 200, body: "run " + n };
}`, key, key, fails)
}

// busy is a function that keeps the runtime occupied for ms milliseconds.
func busy(ms int) string {
	return fmt.Sprintf(`export default async function(event, ctx){
  const end = Date.now() + %d; while (Date.now() < end) {}
  return { statusCode: 200, body: "done" };
}`, ms)
}

func (b *bench) runs(key string) int {
	b.t.Helper()
	raw, err := b.store.KVGet(context.Background(), testTenant, key)
	if errors.Is(err, persistence.ErrNotFound) || raw == "" {
		return 0
	}
	if err != nil {
		b.t.Fatal(err)
	}
	var n int
	if err := json.Unmarshal([]byte(raw), &n); err != nil {
		b.t.Fatalf("the counter holds %q", raw)
	}
	return n
}

var requestSeq atomic.Int64

// waiting builds an invocation whose caller waits for it.
func waiting(function string, timeout time.Duration) domain.InvocationRequest {
	n := requestSeq.Add(1)
	return domain.InvocationRequest{
		ActivationID: fmt.Sprintf("act-%d", n), RequestID: fmt.Sprintf("req-%d", n),
		Tenant: testTenant, Namespace: "default", Ref: domain.Ref{Function: function, Alias: "prod"},
		Trigger:    domain.Trigger{Type: "http", Source: map[string]any{}},
		Principal:  domain.Principal{Sub: "ana", Roles: []string{"cs:function:invoke:http"}},
		DeadlineMS: time.Now().Add(timeout).UnixMilli(),
	}
}

// queued builds an invocation that nobody waits for.
func queued(function string) domain.InvocationRequest {
	req := waiting(function, time.Second)
	req.Trigger = domain.Trigger{Type: "api", Source: map[string]any{"mode": domain.InvokeModeAsync}}
	return req
}

func codeOf(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

// A caller that waits gets the outcome of the function, and the activation
// costs one write: nothing is recorded before the function ran.
func TestACallerThatWaitsGetsTheOutcomeForOneWrite(t *testing.T) {
	b := newBench(t, nil)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	req := waiting("hello", time.Second)
	result, err := b.exec.Invoke(t.Context(), req)
	if err != nil || result.Status != "success" || result.Result == nil || result.Result.Body != "run 1" {
		t.Fatalf("Invoke = %+v, %v", result, err)
	}
	if result.ActivationID != req.ActivationID || result.RequestID != req.RequestID {
		t.Fatalf("the result names %s/%s", result.ActivationID, result.RequestID)
	}
	if b.store.records.Load() != 1 || b.store.starts.Load()+b.store.completes.Load()+b.store.logWrites.Load() != 0 {
		t.Fatalf("writes: %d records, %d starts, %d completions, %d logs; want one record",
			b.store.records.Load(), b.store.starts.Load(), b.store.completes.Load(), b.store.logWrites.Load())
	}
	// What the caller was told can be read back at once.
	rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || rec.Status != "success" || rec.Result == nil || rec.Result.Body != "run 1" || rec.ResolvedVersion != 1 || rec.Trigger.Type != "http" {
		t.Fatalf("the record = %+v, %v", rec, err)
	}
	logs, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
	if err != nil || len(logs.Lines) != 1 || !strings.Contains(logs.Lines[0], "run 1") {
		t.Fatalf("the log = %q, %v", logs.Lines, err)
	}
}

// Work from the queue is recorded when it starts, so that a second delivery
// of the same message finds it.
func TestQueuedWorkIsRecordedWhenItStarts(t *testing.T) {
	b := newBench(t, nil)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	req := queued("hello")
	outcome, err := b.exec.handleQueued(t.Context(), messaging.Delivery{Number: 1}, req)
	if err != nil || outcome.Failed || outcome.RetryAfter != 0 {
		t.Fatalf("outcome = %+v, %v", outcome, err)
	}
	if result := outcome.Result.(domain.InvocationResult); result.Status != "success" || result.Result.Body != "run 1" || result.ActivationID != req.ActivationID {
		t.Fatalf("the answer of the message = %+v", result)
	}
	if b.store.starts.Load() != 1 || b.store.completes.Load() != 1 || b.store.logWrites.Load() != 1 || b.store.records.Load() != 0 {
		t.Fatalf("writes: %d starts, %d completions, %d logs, %d records",
			b.store.starts.Load(), b.store.completes.Load(), b.store.logWrites.Load(), b.store.records.Load())
	}
}

// An invocation whose activation already finished is answered with what was
// stored, whoever asks.
func TestAFinishedActivationIsAnsweredFromItsRecord(t *testing.T) {
	for name, build := range map[string]func(string, time.Duration) domain.InvocationRequest{
		"a caller that waits": waiting,
		"queued work":         func(fn string, _ time.Duration) domain.InvocationRequest { return queued(fn) },
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, nil)
			b.publish("once", counting("ctr:once", 0), 1, 1000)
			req := build("once", time.Second)
			first, err := b.exec.Invoke(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			second, ran, err := b.exec.execute(t.Context(), req)
			if err != nil || ran || second.Status != "success" || second.Result.Body != first.Result.Body {
				t.Fatalf("second run = %+v, ran %v, %v", second, ran, err)
			}
			if n := b.runs("ctr:once"); n != 1 {
				t.Fatalf("the function ran %d times", n)
			}
		})
	}
}

// At a limit of the invoker, a caller that waits is refused at once with an
// error it sees as 429. Nothing ran, so it may come back.
func TestAnInvokerAtALimitRefusesCallersThatWait(t *testing.T) {
	t.Run("the tenant's share", func(t *testing.T) {
		b := newBench(t, nil)
		b.shareTenants(1)
		b.publish("slow", busy(300), 4, 2000)
		refusedWhileBusy(t, b, "slow", cserrors.CSTenantInflightLim)
	})
	t.Run("the invoker's own limit", func(t *testing.T) {
		b := newBench(t, func(cfg *config.Config) { cfg.CSInvokerPool.Workers.MaxInflight = 1 })
		b.publish("slow", busy(300), 4, 2000)
		refusedWhileBusy(t, b, "slow", cserrors.CSConcurrencyLimit)
	})
}

func refusedWhileBusy(t *testing.T, b *bench, function string, want cserrors.Code) {
	t.Helper()
	first := make(chan error, 1)
	go func() {
		_, err := b.exec.Invoke(context.Background(), waiting(function, 2*time.Second))
		first <- err
	}()
	// The first invocation holds its place while the function runs.
	deadline := time.Now().Add(2 * time.Second)
	for b.exec.gate.Running() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	started := time.Now()
	_, err := b.exec.Invoke(t.Context(), waiting(function, 2*time.Second))
	if codeOf(err) != want || httpx.StatusCode(want) != 429 {
		t.Fatalf("second invocation = %v, want %s", err, want)
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond {
		t.Fatalf("the refusal took %v", elapsed)
	}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	// The refused invocation holds nothing: not in the invoker, not in the
	// tenant's share.
	if held := b.exec.gate.Running(); held != 0 {
		t.Fatalf("%d places are held after every invocation ended", held)
	}
	if _, err := b.exec.Invoke(t.Context(), waiting(function, 2*time.Second)); err != nil {
		t.Fatalf("an invocation after the refusal = %v", err)
	}
	// Work that nobody waits for takes the place once it is free.
	if outcome, err := b.exec.handleQueued(t.Context(), messaging.Delivery{Number: 1}, queued(function)); err != nil || outcome.Failed {
		t.Fatalf("queued work after the limit = %+v, %v", outcome, err)
	}
}

// max_concurrency does not refuse: callers wait in line for the function,
// until the deadline of their own invocation.
func TestCallersWaitInLineForAFunctionAtMaxConcurrency(t *testing.T) {
	b := newBench(t, nil)
	b.publish("serial", busy(150), 1, 2000)
	var wg sync.WaitGroup
	took := make([]time.Duration, 2)
	for i := range took {
		wg.Add(1)
		go func() {
			defer wg.Done()
			started := time.Now()
			if result, err := b.exec.Invoke(context.Background(), waiting("serial", 2*time.Second)); err != nil || result.Status != "success" {
				t.Errorf("invocation %d = %+v, %v", i, result, err)
			}
			took[i] = time.Since(started)
		}()
	}
	wg.Wait()
	if slower := max(took[0], took[1]); slower < 280*time.Millisecond {
		t.Fatalf("two runs of a 150 ms function at max_concurrency 1 took %v and %v: they overlapped", took[0], took[1])
	}

	// A caller whose deadline comes while it stands in line is refused, and
	// the function does not run for it.
	b.publish("line", counting("ctr:line", 0), 1, 2000)
	b.holdVersion("line", 1)
	started := time.Now()
	_, err := b.exec.Invoke(t.Context(), waiting("line", 80*time.Millisecond))
	if codeOf(err) != cserrors.CSConcurrencyLimit {
		t.Fatalf("invocation past its deadline in line = %v", err)
	}
	if elapsed := time.Since(started); elapsed < 60*time.Millisecond || elapsed > 400*time.Millisecond {
		t.Fatalf("gave up after %v, want about 80 ms", elapsed)
	}
	if n := b.runs("ctr:line"); n != 0 {
		t.Fatalf("the function ran %d times for a caller that gave up", n)
	}
}

// When the caller goes away the function is interrupted, and what happened
// is still recorded.
func TestACallerThatGoesAwayStopsTheFunctionAndLeavesARecord(t *testing.T) {
	b := newBench(t, nil)
	b.publish("spin", `export default async function(event, ctx){ for(;;){} }`, 1, 20_000)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	req := waiting("spin", 20*time.Second)
	started := time.Now()
	result, err := b.exec.Invoke(ctx, req)
	if elapsed := time.Since(started); elapsed > 400*time.Millisecond {
		t.Fatalf("the invocation returned %v after its caller left at 50 ms", elapsed)
	}
	if err != nil || result.Status != "error" || result.Error == nil || result.Error.Type != "Canceled" {
		t.Fatalf("Invoke = %+v, %v", result, err)
	}
	rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || rec.Status != "error" || rec.Error == nil || rec.Error.Type != "Canceled" {
		t.Fatalf("the record of the canceled invocation = %+v, %v", rec, err)
	}
}

// A caller is answered only after the record is durable. If it cannot be
// written, the caller gets the storage's error, not an outcome nobody could
// read back.
func TestACallerIsNotAnsweredBeforeTheRecordIsWritten(t *testing.T) {
	b := newBench(t, nil)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	b.store.failWrites.Store(true)
	result, err := b.exec.Invoke(t.Context(), waiting("hello", time.Second))
	if codeOf(err) != cserrors.CSStorageUnavailable || result.Status != "" {
		t.Fatalf("Invoke with storage that refuses writes = %+v, %v", result, err)
	}
}

// A bundle is read once and kept by its digest. One that does not match its
// digest never runs.
func TestABundleIsReadOnceAndMustMatchItsDigest(t *testing.T) {
	b := newBench(t, nil)
	b.publish("hello", counting("ctr:hello", 0), 1, 1000)
	for range 3 {
		if _, err := b.exec.Invoke(t.Context(), waiting("hello", time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if reads := b.store.bundleReads.Load(); reads != 1 {
		t.Fatalf("the bundle was read %d times for three invocations", reads)
	}

	tampered := newBench(t, nil)
	tampered.publish("hello", counting("ctr:hello", 0), 1, 1000)
	tampered.store.tamperBundle.Store(true)
	for range 2 {
		_, err := tampered.exec.Invoke(t.Context(), waiting("hello", time.Second))
		if codeOf(err) != cserrors.CSValidationFailed || !strings.Contains(err.Error(), "sha mismatch") {
			t.Fatalf("Invoke with a tampered bundle = %v", err)
		}
	}
	if n, reads := tampered.runs("ctr:hello"), tampered.store.bundleReads.Load(); n != 0 || reads != 2 {
		t.Fatalf("a tampered bundle ran %d times and was read %d times; it must not run nor be kept", n, reads)
	}
}

func TestBundleCacheKeepsWithinItsBounds(t *testing.T) {
	cache := newBundleCache(2, 10)
	cache.Put("a", []byte("aaaa"))
	cache.Put("b", []byte("bbbb"))
	if _, ok := cache.Get("a"); !ok {
		t.Fatal("a is gone")
	}
	// The third does not fit the count: b, the least recently used, goes.
	cache.Put("c", []byte("cc"))
	if _, ok := cache.Get("b"); ok {
		t.Fatal("b stayed although a was used after it")
	}
	// Six more bytes do not fit the size next to a (4) and c (2): a goes.
	cache.Put("d", []byte("dddddd"))
	if _, okA := cache.Get("a"); okA || cache.bytes > 10 || len(cache.entries) > 2 {
		t.Fatalf("the cache holds %d bytes in %d entries, a present: %v", cache.bytes, len(cache.entries), okA)
	}
	// One larger than the whole cache is not kept, and neither is anything
	// when the cache is switched off.
	cache.Put("big", make([]byte, 11))
	if _, ok := cache.Get("big"); ok {
		t.Fatal("a bundle larger than the cache was kept")
	}
	off := newBundleCache(0, 0)
	off.Put("a", []byte("a"))
	if _, ok := off.Get("a"); ok {
		t.Fatal("a cache of size zero kept a bundle")
	}
}

func TestInvocationsMissingWhatNamesThemAreRefused(t *testing.T) {
	b := newBench(t, nil)
	for name, change := range map[string]func(*domain.InvocationRequest){
		"activation": func(r *domain.InvocationRequest) { r.ActivationID = "" },
		"request":    func(r *domain.InvocationRequest) { r.RequestID = "" },
		"tenant":     func(r *domain.InvocationRequest) { r.Tenant = "" },
		"namespace":  func(r *domain.InvocationRequest) { r.Namespace = "" },
		"function":   func(r *domain.InvocationRequest) { r.Ref.Function = "" },
	} {
		req := waiting("hello", time.Second)
		change(&req)
		if _, err := b.exec.Invoke(t.Context(), req); codeOf(err) != cserrors.CSValidationFailed || !strings.Contains(err.Error(), "an invocation needs") {
			t.Errorf("without %s: %v", name, err)
		}
	}
	if b.exec.gate.Running() != 0 {
		t.Fatal("a refused invocation kept its place")
	}
}

// The same invocation arriving twice at once, as two requests with one
// Idempotency-Key do, runs once: the second shares the outcome of the first.
func TestTheSameInvocationTwiceAtOnceRunsOnce(t *testing.T) {
	b := newBench(t, nil)
	b.publish("slow", `export default async function(event, ctx){
  cs.kv.set("ctr:slow", (cs.kv.get("ctr:slow") || 0) + 1);
  const end = Date.now() + 200; while (Date.now() < end) {}
  return { statusCode: 200, body: "done" };
}`, 4, 2000)
	req := waiting("slow", 2*time.Second)
	results := make(chan domain.InvocationResult, 3)
	for range 3 {
		go func() {
			result, err := b.exec.Invoke(context.Background(), req)
			if err != nil {
				t.Error(err)
			}
			results <- result
		}()
	}
	for range 3 {
		if result := <-results; result.Status != "success" || result.Result == nil || result.Result.Body != "done" || result.ActivationID != req.ActivationID {
			t.Fatalf("one of the three callers got %+v", result)
		}
	}
	// One run leaves one record. (The function's own counter would not
	// tell: runs at the same time read it before any of them wrote it.)
	if n, records := b.runs("ctr:slow"), b.store.records.Load(); n != 1 || records != 1 {
		t.Fatalf("the function ran %d times and left %d records for one invocation", n, records)
	}
	if b.exec.flights.Running() != 0 {
		t.Fatal("a finished invocation is still listed as running")
	}
	// A refusal is shared the same way, and does not linger either.
	other := waiting("missing", time.Second)
	if _, err := b.exec.Invoke(t.Context(), other); err == nil || b.exec.flights.Running() != 0 {
		t.Fatalf("an invocation of a function that does not exist: %v", err)
	}
}
