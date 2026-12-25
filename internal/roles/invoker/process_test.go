package invoker

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// The test binary is also the program an invoker starts for each function,
// when a test runs functions in processes of their own.
func TestMain(m *testing.M) {
	// It also builds the sandbox of a cs-python interpreter that an
	// invoker that isolates them starts, as cs-server does.
	python.RunIfSandbox()
	worker.RunIfChild(testRuntimes)
	os.Exit(m.Run())
}

// inProcesses makes the bench run every invocation in a process of its own,
// as an installation does unless it is told otherwise.
func (b *bench) inProcesses() {
	b.t.Helper()
	b.exec.metrics = observability.NewMetrics()
	pool, err := worker.New(worker.Config{
		Spare: 2, Keep: 8, KV: hostservices.NewKV(b.store), CodeQ: hostservices.NewPublisher(b.broker, config.Config{}),
		MaxResultBytes: 256 * 1024, MaxErrorBytes: 64 * 1024, MaxLogBytes: 1024 * 1024,
		Logger:  b.exec.logger,
		Started: b.exec.metrics.FunctionProcess,
		Stopped: b.exec.metrics.FunctionStopped,
	})
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(pool.Close)
	b.exec.workers = pool
}

// publishFor stores a function of any tenant, with the limits and secrets
// of its version.
func (b *bench) publishFor(tenant, name, script string, cfg domain.VersionConfig) {
	b.t.Helper()
	manifest := defaultInvokerManifest()
	manifest.Limits.TimeoutMS = cfg.TimeoutMS
	raw, sha := buildInvokerBundleWithManifest(b.t, manifest, script)
	cfg.MaxConcurrency = max(1, cfg.MaxConcurrency)
	b.createFunction(tenant, name)
	err := b.store.PublishVersion(context.Background(), persistence.Publication{
		Tenant: tenant, Namespace: "default", Function: name, DraftID: "d-" + name, Alias: "prod", Bundle: raw,
		Version: domain.Version{Version: 1, SHA256: sha, Config: cfg},
	})
	if err != nil {
		b.t.Fatal(err)
	}
}

func waitingFor(tenant, function string, timeout time.Duration) domain.InvocationRequest {
	req := waiting(function, timeout)
	req.Tenant = tenant
	return req
}

// In a process of its own a function has what it has inside the invoker, and
// its activation is recorded the same way.
func TestAnInvocationInAProcessOfItsOwn(t *testing.T) {
	b := newBench(t, nil)
	b.inProcesses()
	b.publish("count", counting("ctr:n", 0), 1, 5000)

	req := waiting("count", 5*time.Second)
	result, err := b.exec.Invoke(t.Context(), req)
	if err != nil || result.Status != "success" || result.Result == nil || result.Result.Body != "run 1" {
		t.Fatalf("Invoke = %+v, %v (%+v)", result, err, result.Error)
	}
	// The function's key was written through the invoker, for its tenant.
	if b.runs("ctr:n") != 1 {
		t.Fatalf("the function's counter is %d", b.runs("ctr:n"))
	}
	// One write for an invocation whose caller waits, as inside the invoker.
	if b.store.records.Load() != 1 || b.store.starts.Load() != 0 {
		t.Fatalf("%d records and %d starts", b.store.records.Load(), b.store.starts.Load())
	}
	rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
	if err != nil || rec.Status != "success" {
		t.Fatalf("the activation = %+v, %v", rec, err)
	}
	page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
	if err != nil || len(page.Lines) != 1 || page.Lines[0] != `[info] run 1` {
		t.Fatalf("the log = %+v, %v", page, err)
	}
	if got := metricValue(t, b.exec.metrics, "cs_invoker_function_processes_total", `start="spare"`); got != 1 {
		t.Fatalf("cs_invoker_function_processes_total{start=spare} = %v", got)
	}

	// Queued work goes the same way.
	queuedReq := queued("count")
	if result, err := b.exec.Invoke(t.Context(), queuedReq); err != nil || result.Status != "success" || result.Result.Body != "run 2" {
		t.Fatalf("queued Invoke = %+v, %v", result, err)
	}
}

// The acceptance of the phase, through the invoker: a function that takes
// more memory than its version may is ended with an error that says so, and
// recorded, while a function of another tenant that runs at the same time
// finishes as usual. The invoker goes on serving afterwards.
func TestAFunctionOverItsMemoryLimitDoesNotDisturbAnotherTenant(t *testing.T) {
	b := newBench(t, nil)
	b.inProcesses()
	b.publishFor("tenant-a", "hungry", `export default function() {
  cs.log.info("about to grow");
  const keep = [];
  for (;;) { keep.push(new Array(100000).fill(7)) }
}`, domain.VersionConfig{TimeoutMS: 20000, MemoryMB: 32})
	b.publishFor("tenant-b", "steady", busy(500), domain.VersionConfig{TimeoutMS: 20000, MemoryMB: 64})

	var wg sync.WaitGroup
	var steady domain.InvocationResult
	var steadyErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		steady, steadyErr = b.exec.Invoke(context.Background(), waitingFor("tenant-b", "steady", 20*time.Second))
	}()
	req := waitingFor("tenant-a", "hungry", 20*time.Second)
	result, err := b.exec.Invoke(t.Context(), req)
	wg.Wait()

	if err != nil || result.Status != "error" || result.Error == nil || result.Error.Type != runtime.ErrorTypeMemoryLimit {
		t.Fatalf("the hungry function = %+v, %v (%+v)", result, err, result.Error)
	}
	if result.Error.Message != "the function used more memory than its limit of 32 MB" {
		t.Fatalf("message = %q", result.Error.Message)
	}
	if steadyErr != nil || steady.Status != "success" || steady.Result.Body != "done" {
		t.Fatalf("the other tenant's function = %+v, %v", steady, steadyErr)
	}
	// It is on record like any failed invocation, with what it logged.
	rec, err := b.store.GetActivation(t.Context(), "tenant-a", req.ActivationID)
	if err != nil || rec.Status != "error" || rec.Error == nil || rec.Error.Type != runtime.ErrorTypeMemoryLimit {
		t.Fatalf("the activation = %+v, %v", rec, err)
	}
	page, err := b.store.ListLogs(t.Context(), "tenant-a", req.ActivationID, 0, 10)
	if err != nil || len(page.Lines) != 1 || page.Lines[0] != `[info] about to grow` {
		t.Fatalf("the log = %+v, %v", page, err)
	}
	if got := metricValue(t, b.exec.metrics, "cs_invoker_functions_stopped_total", `reason="memory"`); got != 1 {
		t.Fatalf("cs_invoker_functions_stopped_total{reason=memory} = %v", got)
	}
	// The ended process never said which runtime it ran; the count does.
	if got := metricValue(t, b.exec.metrics, "cs_invocations_total", `runtime="cs-js",status="error",tenant="tenant-a"`); got != 1 {
		t.Fatalf("cs_invocations_total of the ended function, by runtime = %v", got)
	}
	// The place it held is free again, and the invoker serves on.
	if b.exec.gate.Running() != 0 {
		t.Fatal("the ended invocation kept its place")
	}
	if again, err := b.exec.Invoke(t.Context(), waitingFor("tenant-b", "steady", 20*time.Second)); err != nil || again.Status != "success" {
		t.Fatalf("the next invocation = %+v, %v", again, err)
	}
}

// A function sees its secrets, and what it logs or fails with does not show
// them to whoever reads the activation. What it answers is its own business.
func TestSecretsAreKeptOutOfLogsAndErrors(t *testing.T) {
	for _, mode := range []string{config.IsolationNone, config.IsolationProcess} {
		t.Run(mode, func(t *testing.T) {
			b := newBench(t, nil)
			if mode == config.IsolationProcess {
				b.inProcesses()
			}
			secrets := secretsmemory.New(nil)
			secrets.Set(testTenant+"/TOKEN", `tok-"quoted"-9f8e7d`)
			secrets.Set(testTenant+"/PIN", "12")
			b.exec.secretsProvider = secrets
			cfg := domain.VersionConfig{TimeoutMS: 5000, MemoryMB: 64, Secrets: []string{"TOKEN", "PIN"}}
			b.publishFor(testTenant, "leaky", `export default function() {
  const token = cs.env.get("TOKEN");
  cs.log.info("calling with " + token);
  cs.log.info({ auth: "Bearer " + token, pin: cs.env.get("PIN"), n: 12 });
  if (token.length > 0) { throw new Error("upstream refused " + token) }
}`, cfg)
			b.publishFor(testTenant, "echo", `export default function() {
  return { statusCode: 200, body: cs.env.get("TOKEN") }
}`, cfg)

			req := waiting("leaky", 5*time.Second)
			result, err := b.exec.Invoke(t.Context(), req)
			if err != nil || result.Status != "error" || result.Error == nil {
				t.Fatalf("Invoke = %+v, %v", result, err)
			}
			if strings.Contains(result.Error.Message, "9f8e7d") || !strings.Contains(result.Error.Message, "upstream refused [redacted]") {
				t.Fatalf("the error the caller gets = %q", result.Error.Message)
			}
			rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
			if err != nil || rec.Error == nil || strings.Contains(rec.Error.Message, "9f8e7d") {
				t.Fatalf("the error on record = %+v, %v", rec.Error, err)
			}
			page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
			if err != nil || len(page.Lines) != 2 {
				t.Fatalf("the log = %+v, %v", page, err)
			}
			if page.Lines[0] != `[info] calling with [redacted]` {
				t.Fatalf("first line = %s", page.Lines[0])
			}
			// The same secret inside a logged object, and a secret too short
			// to look for, which would blank out every 12 there is.
			if strings.Contains(page.Lines[1], "9f8e7d") || !strings.Contains(page.Lines[1], `"auth":"Bearer [redacted]"`) || !strings.Contains(page.Lines[1], `"pin":"12"`) || !strings.Contains(page.Lines[1], `"n":12`) {
				t.Fatalf("second line = %s", page.Lines[1])
			}

			// The answer of a function is not touched.
			if result, err := b.exec.Invoke(t.Context(), waiting("echo", 5*time.Second)); err != nil || result.Result == nil || result.Result.Body != `tok-"quoted"-9f8e7d` {
				t.Fatalf("a function that answers with its secret = %+v, %v", result, err)
			}
		})
	}
}

func TestTheRuntimeOfABundle(t *testing.T) {
	raw, _ := buildInvokerBundleWithManifest(t, defaultInvokerManifest(), `export default function() {}`)
	if got := runtimeOfBundle(raw); got != domain.RuntimeCSJS {
		t.Fatalf("the runtime of a cs-js bundle = %q", got)
	}
	if got, want := capabilitiesOfBundle(raw), defaultInvokerManifest().Capabilities; !reflect.DeepEqual(got, want) {
		t.Fatalf("the capabilities of the bundle = %+v, its manifest has %+v", got, want)
	}
	for name, broken := range map[string][]byte{"nothing": nil, "not a bundle": []byte("not a tar archive at all, just some bytes"), "cut short": raw[:100]} {
		if got := runtimeOfBundle(broken); got != "unknown" {
			t.Fatalf("the runtime of %s = %q", name, got)
		}
		if got := capabilitiesOfBundle(broken); !reflect.DeepEqual(got, domain.ManifestCapabilities{}) {
			t.Fatalf("the capabilities of %s = %+v, want none", name, got)
		}
	}
}

// The capabilities of a bundle the invoker holds are read once, for as long
// as it holds the bundle, and are those of its manifest; those of a bundle
// it does not hold are read every time.
func TestTheCapabilitiesOfAHeldBundleAreReadOnce(t *testing.T) {
	manifest := defaultInvokerManifest()
	raw, sha := buildInvokerBundleWithManifest(t, manifest, `export default function() {}`)
	manifest.Capabilities.KV.Prefixes = []string{"other:"}
	other, otherSHA := buildInvokerBundleWithManifest(t, manifest, `export default function() {}`)
	cache := newBundleCache(1, 1<<20)
	cache.Put(sha, raw)
	if got, want := cache.capabilitiesOf(sha, raw), capabilitiesOfBundle(raw); !reflect.DeepEqual(got, want) {
		t.Fatalf("the capabilities of a held bundle = %+v, want %+v", got, want)
	}
	if len(cache.capabilities) != 1 {
		t.Fatalf("the capabilities of a held bundle were not kept: %v", cache.capabilities)
	}
	if got, want := cache.capabilitiesOf(otherSHA, other), capabilitiesOfBundle(other); !reflect.DeepEqual(got, want) {
		t.Fatalf("the capabilities of a bundle not held = %+v, want %+v", got, want)
	}
	// The other bundle takes the only place, and the first goes with what was
	// read of it.
	cache.Put(otherSHA, other)
	if _, kept := cache.capabilities[sha]; kept || len(cache.capabilities) != 0 {
		t.Fatalf("the capabilities of a bundle let go of are kept: %v", cache.capabilities)
	}
	var none *bundleCache
	if got, want := none.capabilitiesOf(sha, raw), capabilitiesOfBundle(raw); !reflect.DeepEqual(got, want) {
		t.Fatalf("without a cache the capabilities = %+v, want %+v", got, want)
	}
}

// The isolation that matters most: a process that ran one tenant's function
// never runs another tenant's, even when the two are the same code under the
// same name.
func TestTenantsNeverShareAProcess(t *testing.T) {
	b := newBench(t, nil)
	b.inProcesses()
	same := `export default function(event, ctx) { return { statusCode: 200, body: ctx.tenant } }`
	cfg := domain.VersionConfig{TimeoutMS: 5000, MemoryMB: 64}
	b.publishFor("tenant-a", "same", same, cfg)
	b.publishFor("tenant-b", "same", same, cfg)
	kept := func() float64 {
		return metricValue(t, b.exec.metrics, "cs_invoker_function_processes_total", `start="kept"`)
	}
	call := func(tenant string) {
		t.Helper()
		result, err := b.exec.Invoke(t.Context(), waitingFor(tenant, "same", 5*time.Second))
		if err != nil || result.Status != "success" || result.Result.Body != tenant {
			t.Fatalf("%s's call = %+v, %v", tenant, result, err)
		}
	}
	call("tenant-a")
	call("tenant-b")
	if kept() != 0 {
		t.Fatal("the second tenant's function ran in the process of the first")
	}
	// Each tenant's next call finds its own.
	call("tenant-a")
	call("tenant-b")
	if kept() != 2 {
		t.Fatalf("%v calls ran in a kept process; each tenant's second one should have", kept())
	}
}

// The limit of the version holds for a module inside the invoker too.
func TestTheVersionsMemoryLimitHoldsInsideTheInvoker(t *testing.T) {
	b := newBench(t, nil)
	manifest := defaultInvokerManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSWASM, "module.wasm"
	manifest.Limits.MemoryMB, manifest.Limits.TimeoutMS = 1024, 5000
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	// A module that declares 20 MiB: within the manifest's limit.
	module := wasmmod.Module{MinPages: 320, Handle: wasmmod.ReturnEmpty}.Build()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, f := range []struct {
		name string
		data []byte
	}{{"manifest.json", rawManifest}, {"module.wasm", module}} {
		_ = tw.WriteHeader(&tar.Header{Name: f.name, Mode: 0o644, Size: int64(len(f.data))})
		_, _ = tw.Write(f.data)
	}
	_ = tw.Close()
	digest := sha256.Sum256(buf.Bytes())
	for name, memoryMB := range map[string]int{"roomy": 64, "tight": 16} {
		b.createFunction(testTenant, name)
		err := b.store.PublishVersion(t.Context(), persistence.Publication{
			Tenant: testTenant, Namespace: "default", Function: name, DraftID: "d-" + name, Alias: "prod", Bundle: buf.Bytes(),
			Version: domain.Version{Version: 1, SHA256: hex.EncodeToString(digest[:]), Config: domain.VersionConfig{TimeoutMS: 5000, MemoryMB: memoryMB, MaxConcurrency: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if result, err := b.exec.Invoke(t.Context(), waiting("roomy", 5*time.Second)); err != nil || result.Status != "success" {
		t.Fatalf("the module with 64 MB = %+v, %v (%+v)", result, err, result.Error)
	}
	result, err := b.exec.Invoke(t.Context(), waiting("tight", 5*time.Second))
	if err != nil || result.Status != "error" || result.Error == nil || result.Error.Type != runtime.ErrorTypeMemoryLimit {
		t.Fatalf("the module with 16 MB = %+v, %v (%+v)", result, err, result.Error)
	}
}

func TestRedactingSecrets(t *testing.T) {
	out := runtime.ExecutionOutput{
		Logs:  []string{"key abcdef and abcdefgh", "nothing here", "short xy stays"},
		Error: &domain.InvocationError{Type: "Exception", Message: "failed with abcdefgh", Stack: "at f (abcdef)"},
	}
	original := out.Error
	redactSecrets(&out, map[string]string{"A": "abcdef", "B": "abcdefgh", "C": "xy", "D": ""})
	if out.Logs[0] != "key [redacted] and [redacted]" || out.Logs[1] != "nothing here" || out.Logs[2] != "short xy stays" {
		t.Fatalf("logs = %q", out.Logs)
	}
	if out.Error.Message != "failed with [redacted]" || out.Error.Stack != "at f ([redacted])" || out.Error.Type != "Exception" {
		t.Fatalf("error = %+v", out.Error)
	}
	// The error it was given is not written to: another reader may hold it.
	if original.Message != "failed with abcdefgh" {
		t.Fatalf("the original error was changed: %+v", original)
	}
	// Of two secrets that start alike, the longer is looked for first,
	// whatever order they come in.
	for range 20 {
		both := runtime.ExecutionOutput{Logs: []string{"abcdefgh"}}
		redactSecrets(&both, map[string]string{"A": "abcdef", "B": "abcdefgh", "C": "abcd"})
		if both.Logs[0] != "[redacted]" {
			t.Fatalf("a secret that contains another = %q", both.Logs[0])
		}
	}
	// Two secrets that overlap where neither contains the other go
	// together: nothing of either is left.
	overlap := runtime.ExecutionOutput{Logs: []string{"--xxabcdef--"}}
	redactSecrets(&overlap, map[string]string{"A": "abcdef", "B": "xxabc"})
	if overlap.Logs[0] != "--[redacted]--" {
		t.Fatalf("overlapping secrets = %q", overlap.Logs[0])
	}
	// Without secrets nothing is looked for, and nothing breaks.
	empty := runtime.ExecutionOutput{Logs: []string{"a"}}
	redactSecrets(&empty, nil)
	redactSecrets(&empty, map[string]string{"A": "abc"})
	if empty.Logs[0] != "a" || empty.Error != nil {
		t.Fatalf("output without secrets = %+v", empty)
	}
}

// An installation that asks for processes gets them from New, and one that
// asks for none runs functions in place.
func TestNewFollowsTheIsolationMode(t *testing.T) {
	deps := func(mode string) roles.Deps {
		cfg := config.Config{}
		cfg.CSInvokerPool.Isolation.Mode = mode
		cfg.CSInvokerPool.Isolation.Spare = 1
		cfg.Plugins.Messaging.CodeQ.Credential = "key"
		cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
		installation, err := invoke.NewInstallation(cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		return roles.Deps{Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Metrics: observability.NewMetrics(), Installation: installation}
	}
	for mode, wantPool := range map[string]bool{config.IsolationProcess: true, config.IsolationNone: false, "": false} {
		e, err := New(deps(mode))
		if err != nil {
			t.Fatalf("New with mode %q: %v", mode, err)
		}
		if (e.workers != nil) != wantPool {
			t.Fatalf("mode %q: a pool of processes = %v", mode, e.workers != nil)
		}
		e.Close()
		e.Close() // closing twice is harmless
	}
	// What cannot be given to a process did not run, and is the invoker's
	// failure, not the function's.
	if code := httpx.StatusCode(cserrors.CSInvokerUnavailable); code != 503 {
		t.Fatalf("CS_INVOKER_UNAVAILABLE is HTTP %d", code)
	}
}

// metricValue reads the sum of the series of a metric whose labels include
// the given one, from what the metrics endpoint serves.
func metricValue(t *testing.T, m *observability.Metrics, name, label string) float64 {
	t.Helper()
	recorder := httptest.NewRecorder()
	m.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	total := 0.0
	for _, line := range strings.Split(recorder.Body.String(), "\n") {
		if !strings.HasPrefix(line, name+"{") || !strings.Contains(line, label) {
			continue
		}
		fields := strings.Fields(line)
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			t.Fatalf("metric line %q: %v", line, err)
		}
		total += value
	}
	return total
}
