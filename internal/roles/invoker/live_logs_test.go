package invoker

import (
	"context"
	"encoding/json"
	"os/exec"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation/livelog"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// gateKey is the key a gated function reads between its two lines: the read
// waits until the test opens the gate (countingStore.gate).
const gateKey = "ctr:gate"

// KVGet holds a read of gateKey while the gate is closed.
func (s *countingStore) KVGet(ctx context.Context, tenant, key string) (string, error) {
	if key == gateKey && s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return s.Provider.KVGet(ctx, tenant, key)
}

// AppendLiveLog counts the writes of live logs and keeps their lines by
// activation, and fails them while failLive says so.
func (s *countingStore) AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error {
	s.liveWrites.Add(1)
	s.liveMu.Lock()
	if s.liveLines == nil {
		s.liveLines = map[string][]string{}
	}
	s.liveLines[part.ActivationID] = append(s.liveLines[part.ActivationID], part.Lines...)
	s.liveMu.Unlock()
	if s.failLive.Load() {
		return errStorageDown
	}
	return s.Provider.AppendLiveLog(ctx, part)
}

// StartLiveLog fails while failLiveStart says so.
func (s *countingStore) StartLiveLog(ctx context.Context, run domain.LiveLogRun) error {
	if s.failLiveStart.Load() {
		return errStorageDown
	}
	return s.Provider.StartLiveLog(ctx, run)
}

// DropLiveLog counts the removals that are done.
func (s *countingStore) DropLiveLog(ctx context.Context, tenant, activationID, run string) error {
	defer s.drops.Add(1)
	return s.Provider.DropLiveLog(ctx, tenant, activationID, run)
}

// liveOf returns the lines given to the live writes of an activation.
func (s *countingStore) liveOf(activationID string) []string {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	return slices.Clone(s.liveLines[activationID])
}

// gatedFunctions are functions of each runtime that log a line, read
// gateKey, log another line and answer.
var gatedFunctions = map[string]map[string][]byte{
	domain.RuntimeCSJS: {"function.js": []byte(`export default function(event, ctx) {
  cs.log.info("first " + cs.env.get("TOKEN"));
  cs.kv.get("` + gateKey + `");
  cs.log.warn("second");
  return { statusCode: 200, body: "ok" };
}`)},
	domain.RuntimeCSPython: {"function.py": []byte(`import cs

def handler(event, ctx):
    cs.log.info("first " + cs.env.get("TOKEN"))
    cs.kv.get("` + gateKey + `")
    cs.log.warn("second")
    return {"statusCode": 200, "body": "ok"}
`)},
	domain.RuntimeCSWASM: {"module.wasm": gatedModule()},
}

// gatedModule is the module of gatedFunctions: it logs "first s3cr3t",
// which the invoker redacts as it does the secret in the other runtimes,
// reads gateKey and logs "second".
func gatedModule() []byte {
	data := make([]byte, 16)
	text := func(s string) []byte {
		ptr := int32(len(data))
		data = append(data, s...)
		return append(wasmmod.I32Const(ptr), wasmmod.I32Const(int32(len(s)))...)
	}
	status := []wasmmod.ValueType{wasmmod.I32}
	args := []wasmmod.ValueType{wasmmod.I32, wasmmod.I32, wasmmod.I32}
	imports := []wasmmod.Import{{Name: "cs_log_write", Params: args, Results: status}, {Name: "cs_kv_get2", Params: args, Results: status}}
	var body []byte
	body = append(append(append(body, wasmmod.I32Const(0)...), text("first s3cr3t")...), wasmmod.Call(0)...)
	body = append(body, 0x1a) // drop
	body = append(append(append(body, text(gateKey)...), wasmmod.I32Const(1024)...), wasmmod.Call(1)...)
	body = append(body, 0x1a)
	body = append(append(append(body, wasmmod.I32Const(1)...), text("second")...), wasmmod.Call(0)...)
	body = append(body, 0x1a)
	answer := `{"statusCode":200,"body":"ok"}`
	ptr := uint32(len(data))
	text(answer)
	body = append(body, wasmmod.Answer(ptr, uint32(len(answer)))...)
	return wasmmod.Module{MinPages: 1, Imports: imports, Data: data, Handle: body}.Build()
}

// publishRuntime stores a function of the runtime rt made of files, with the
// configuration cfg and the secret TOKEN.
func (b *bench) publishRuntime(name, rt string, files map[string][]byte, cfg domain.VersionConfig) {
	b.t.Helper()
	manifest := defaultInvokerManifest()
	manifest.Runtime = rt
	manifest.Entry = map[string]string{domain.RuntimeCSJS: "function.js", domain.RuntimeCSWASM: "module.wasm", domain.RuntimeCSPython: "function.py"}[rt]
	manifest.Limits.TimeoutMS = 20_000
	raw, err := json.Marshal(manifest)
	if err != nil {
		b.t.Fatal(err)
	}
	all := map[string][]byte{"manifest.json": raw}
	for k, v := range files {
		all[k] = v
	}
	bundleRaw, sha, _, err := bundle.BuildCanonical(all)
	if err != nil {
		b.t.Fatal(err)
	}
	cfg.TimeoutMS, cfg.MaxConcurrency, cfg.Secrets = 20_000, 1, []string{"TOKEN=app/token"}
	b.createFunction(testTenant, name)
	if err := b.store.PublishVersion(context.Background(), persistence.Publication{
		Tenant: testTenant, Namespace: "default", Function: name, DraftID: "d-" + name, Alias: "prod", Bundle: bundleRaw,
		Version: domain.Version{Version: 1, SHA256: sha, Config: cfg},
	}); err != nil {
		b.t.Fatal(err)
	}
}

// eventually waits up to five seconds for ok.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen within 5 s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startGated runs req in the background, with the gate closed, and returns
// what ends it.
func (b *bench) startGated(req domain.InvocationRequest) (ended <-chan domain.InvocationResult) {
	b.t.Helper()
	done := make(chan domain.InvocationResult, 1)
	// A test that fails while the function waits lets it go on, so that it
	// ends with the test.
	b.t.Cleanup(func() {
		b.openGate()
		<-done
	})
	go func() {
		result, err := b.exec.Invoke(context.Background(), req)
		if err != nil {
			b.t.Errorf("Invoke: %v", err)
		}
		done <- result
		close(done)
	}()
	return done
}

// openGate lets a gated function go on.
func (b *bench) openGate() { b.gateOnce.Do(func() { close(b.store.gate) }) }

// A function whose log is live has its lines read while it runs: the first
// line, with its secret taken out, is there before the function goes on,
// and once it ended its whole log is there, the same lines at the same
// offsets. It holds for every runtime, inside the invoker and in a process
// of its own, for a caller that waits and for queued work.
func TestALiveLogIsReadWhileTheFunctionRuns(t *testing.T) {
	for _, rt := range []string{domain.RuntimeCSJS, domain.RuntimeCSWASM, domain.RuntimeCSPython} {
		for _, apart := range []bool{false, true} {
			for _, queuedWork := range []bool{false, true} {
				name := rt + map[bool]string{false: "/in-invoker", true: "/in-process"}[apart] + map[bool]string{false: "/waits", true: "/queued"}[queuedWork]
				t.Run(name, func(t *testing.T) {
					if rt == domain.RuntimeCSPython {
						if _, err := exec.LookPath("python3"); err != nil {
							t.Skipf("python3 not on PATH: %v", err)
						}
					}
					b := newBench(t, nil)
					b.exec.secretsProvider = secretsmemory.New(map[string]string{testTenant + "/app/token": "s3cr3t"})
					b.exec.liveLogs = livelog.Options{Interval: 20 * time.Millisecond, Gap: time.Millisecond}
					if apart {
						b.inProcesses()
					}
					b.store.gate = make(chan struct{})
					b.publishRuntime("gated", rt, gatedFunctions[rt], domain.VersionConfig{Logs: domain.LogsLive})
					req := waitingFor(testTenant, "gated", 20*time.Second)
					if queuedWork {
						req = queued("gated")
					}
					ended := b.startGated(req)
					eventually(t, "the first line", func() bool {
						page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
						return err == nil && len(page.Lines) > 0
					})
					page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
					if err != nil || page.End || !slices.Equal(page.Lines, []string{"[info] first [redacted]"}) {
						t.Fatalf("the log while the function waits = %+v, %v", page, err)
					}
					select {
					case result := <-ended:
						t.Fatalf("the function ended before the gate opened: %+v", result)
					default:
					}
					b.openGate()
					if result := <-ended; result.Status != "success" {
						t.Fatalf("the function = %+v", result)
					}
					page, err = b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
					if err != nil || !page.End || !slices.Equal(page.Lines, []string{"[info] first [redacted]", "[warn] second"}) {
						t.Fatalf("the whole log = %+v, %v", page, err)
					}
				})
			}
		}
	}
}

// A function whose log is written at the end, the default, writes nothing
// while it runs.
func TestALogWrittenAtTheEndIsNotWrittenWhileTheFunctionRuns(t *testing.T) {
	for _, apart := range []bool{false, true} {
		b := newBench(t, nil)
		b.exec.secretsProvider = secretsmemory.New(map[string]string{testTenant + "/app/token": "s3cr3t"})
		b.exec.liveLogs = livelog.Options{Interval: time.Millisecond, Gap: time.Millisecond}
		if apart {
			b.inProcesses()
		}
		b.store.gate = make(chan struct{})
		b.publishRuntime("gated", domain.RuntimeCSJS, gatedFunctions[domain.RuntimeCSJS], domain.VersionConfig{})
		req := queued("gated")
		ended := b.startGated(req)
		time.Sleep(200 * time.Millisecond)
		if page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10); err != nil || len(page.Lines) != 0 {
			t.Fatalf("the log while the function waits = %+v, %v", page, err)
		}
		b.openGate()
		<-ended
		if n := b.store.liveWrites.Load(); n != 0 {
			t.Fatalf("%d live writes for a log written at the end", n)
		}
	}
}

// Writes of a live log that fail fail nothing: the function answers, the
// failures are counted, and its whole log is stored at the end.
func TestALiveLogThatCannotBeWrittenFailsNothing(t *testing.T) {
	b := newBench(t, nil)
	b.exec.secretsProvider = secretsmemory.New(map[string]string{testTenant + "/app/token": "s3cr3t"})
	b.exec.liveLogs = livelog.Options{Interval: time.Millisecond, Gap: time.Millisecond, Metrics: &liveCounts{}}
	b.store.gate = make(chan struct{})
	b.store.failLive.Store(true)
	b.publishRuntime("gated", domain.RuntimeCSJS, gatedFunctions[domain.RuntimeCSJS], domain.VersionConfig{Logs: domain.LogsLive})
	req := queued("gated")
	ended := b.startGated(req)
	eventually(t, "a failed live write", func() bool { return b.store.liveWrites.Load() > 1 })
	b.openGate()
	if result := <-ended; result.Status != "success" {
		t.Fatalf("the function = %+v", result)
	}
	if failed := b.exec.liveLogs.Metrics.(*liveCounts).failed.Load(); failed == 0 {
		t.Fatal("the failed writes were not counted")
	}
	page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
	if err != nil || !page.End || len(page.Lines) != 2 {
		t.Fatalf("the whole log = %+v, %v", page, err)
	}
}

// A sampling that keeps no log keeps a live one: lines a reader may have
// read are not taken back. One that records nothing writes nothing.
func TestTheSamplingOfALiveLog(t *testing.T) {
	for name, tt := range map[string]struct {
		policy      domain.SamplingPolicy
		lines       int
		liveWritten bool
	}{
		"a skeleton keeps the log": {domain.SamplingPolicy{Mode: domain.SamplingModeTail, TailOnSlowMs: 60_000}, 2, true},
		"nothing recorded":         {domain.SamplingPolicy{Mode: domain.SamplingModeProbabilistic, Probability: 0}, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, nil)
			b.exec.secretsProvider = secretsmemory.New(map[string]string{testTenant + "/app/token": "s3cr3t"})
			b.exec.liveLogs = livelog.Options{Interval: time.Millisecond, Gap: time.Millisecond}
			b.publishRuntime("gated", domain.RuntimeCSJS, gatedFunctions[domain.RuntimeCSJS], domain.VersionConfig{Logs: domain.LogsLive})
			b.store.gate = make(chan struct{})
			// A tick of a schedule: queued work that a sampling may leave
			// unrecorded, which an asynchronous invoke, read back as its
			// outcome, is not.
			req := queued("gated")
			policy := tt.policy
			req.Trigger = domain.Trigger{Type: "schedule", Sampling: &policy}
			ended := b.startGated(req)
			if tt.liveWritten {
				eventually(t, "a live write", func() bool { return b.store.liveWrites.Load() > 0 })
			} else {
				time.Sleep(100 * time.Millisecond)
			}
			b.openGate()
			if result := <-ended; result.Status != "success" {
				t.Fatalf("the function = %+v", result)
			}
			page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
			if err != nil || len(page.Lines) != tt.lines {
				t.Fatalf("the log = %+v, %v", page, err)
			}
			if written := b.store.liveWrites.Load() > 0; written != tt.liveWritten {
				t.Fatalf("live writes: %v, want %v", written, tt.liveWritten)
			}
		})
	}
}

// A function that a function whose log is live calls writes its lines to a
// log of its own, never to the live log of its caller.
func TestACalledFunctionDoesNotWriteToTheLiveLogOfItsCaller(t *testing.T) {
	callsInBothModes(t, nil, func(t *testing.T, b *bench) {
		b.exec.liveLogs = livelog.Options{Interval: time.Millisecond, Gap: time.Millisecond}
		b.store.gate = make(chan struct{})
		b.publishCalling("caller", `export default function(event, ctx) {
  cs.log.info("caller before");
  cs.invoke("callee@prod", {});
  cs.log.info("caller after");
  cs.kv.get("`+gateKey+`");
  return { statusCode: 200, body: "ok" };
}`, domain.VersionConfig{TimeoutMS: 10_000, Logs: domain.LogsLive}, "callee")
		b.publishCalling("callee", `export default function() { cs.log.info("callee says"); return { statusCode: 200, body: "ok" }; }`, domain.VersionConfig{TimeoutMS: 10_000})
		req := waiting("caller", 10*time.Second)
		ended := b.startGated(req)
		eventually(t, "the caller's lines", func() bool { return len(b.store.liveOf(req.ActivationID)) == 2 })
		b.openGate()
		if result := <-ended; result.Status != "success" {
			t.Fatalf("the caller = %+v", result)
		}
		if lines := b.store.liveOf(req.ActivationID); !slices.Equal(lines, []string{"[info] caller before", "[info] caller after"}) {
			t.Fatalf("the live log of the caller holds %q", lines)
		}
	})
}

// liveCounts counts what a livelog.Writer reports.
type liveCounts struct{ written, failed atomic.Int64 }

func (c *liveCounts) LiveLogWritten(int) { c.written.Add(1) }
func (c *liveCounts) LiveLogFailed(int)  { c.failed.Add(1) }
