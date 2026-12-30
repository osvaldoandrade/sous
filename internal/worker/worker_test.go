//go:build unix

package worker

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// testChild makes the test binary, started as a function's process, misbehave
// in a chosen way. A Pool passes little of its environment on, so tests set it
// through env(1) in the command.
const testChild = "SOUS_TEST_CHILD"

func TestMain(m *testing.M) {
	// A function's process starts the test binary again to build the
	// sandbox of a cs-python interpreter, as it starts cs-server.
	python.RunIfSandbox()
	switch os.Getenv(testChild) {
	case "mute":
		// Never says it is ready.
		time.Sleep(time.Minute)
		os.Exit(0)
	case "hang", "crash":
		// Takes the invocation, then neither runs nor answers it.
		out := os.NewFile(childWriteFD, "out")
		in := bufio.NewReader(os.NewFile(childReadFD, "in"))
		_ = writeFrame(out, frameReady, nil)
		_, _, _ = readFrame(in, maxFrameBytes)
		_, _, _ = readFrame(in, maxFrameBytes)
		_ = writeFrame(out, frameLog, []byte("[info] took the invocation"))
		if os.Getenv(testChild) == "crash" {
			fmt.Fprintln(os.Stderr, "something broke")
			os.Exit(3)
		}
		time.Sleep(time.Minute)
		os.Exit(0)
	case "env", "flood":
		out := os.NewFile(childWriteFD, "out")
		in := bufio.NewReader(os.NewFile(childReadFD, "in"))
		_ = writeFrame(out, frameReady, nil)
		_, _, _ = readFrame(in, maxFrameBytes)
		_, _, _ = readFrame(in, maxFrameBytes)
		if os.Getenv(testChild) == "env" {
			// Says what environment it was started with.
			for _, entry := range os.Environ() {
				_ = writeFrame(out, frameLog, []byte(entry))
			}
		} else {
			// Logs without regard for any limit.
			for range 100 {
				_ = writeFrame(out, frameLog, bytes.Repeat([]byte("x"), 1000))
			}
		}
		_ = writeJSON(out, frameDone, doneMessage{Output: runtime.ExecutionOutput{Status: "success", Result: &domain.FunctionResponse{StatusCode: 200}}})
		time.Sleep(time.Minute)
		os.Exit(0)
	case "deaf":
		// Says it is ready, then stops listening, and lives on.
		out := os.NewFile(childWriteFD, "out")
		_ = writeFrame(out, frameReady, nil)
		_ = os.NewFile(childReadFD, "in").Close()
		time.Sleep(time.Minute)
		os.Exit(0)
	case "burn":
		// Uses processor time until the system ends it.
		setCPULimit(1)
		var spins atomic.Uint64
		for range goruntime.NumCPU() {
			go func() {
				for {
					spins.Add(1)
				}
			}()
		}
		select {}
	case "bundles":
		// Runs functions as usual, and answers for one of cs-python with
		// what the open bundles of the process count.
		RunIfChild(reportsOpenBundles)
	}
	RunIfChild(testRuntimes)
	// As cs-server does, and as the tests of what a function can reach
	// through /proc need.
	Protect()
	os.Exit(m.Run())
}

// misbehaving is the command of a process that acts as testChild says.
func misbehaving(t *testing.T, how string) []string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return []string{"/usr/bin/env", testChild + "=" + how, self}
}

type recordingKV struct {
	mu    sync.Mutex
	data  map[string]string
	calls []string
	// fail makes every call fail with it; boom makes Get panic.
	fail error
	boom bool
}

func (k *recordingKV) note(call string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.calls = append(k.calls, call)
}

func (k *recordingKV) Get(_ context.Context, tenant, key string) (string, error) {
	k.note("get " + tenant + " " + key)
	if k.boom {
		panic("the storage driver broke")
	}
	if k.fail != nil {
		return "", k.fail
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.data[tenant+"/"+key], nil
}

func (k *recordingKV) Set(_ context.Context, tenant, key, value string, ttl int) error {
	k.note(fmt.Sprintf("set %s %s %s %d", tenant, key, value, ttl))
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.data == nil {
		k.data = map[string]string{}
	}
	k.data[tenant+"/"+key] = value
	return k.fail
}

func (k *recordingKV) Del(_ context.Context, tenant, key string) error {
	k.note("del " + tenant + " " + key)
	return k.fail
}

func (k *recordingKV) Incr(_ context.Context, tenant, key string, delta int64, ttl int) (int64, error) {
	k.note(fmt.Sprintf("incr %s %s %d %d", tenant, key, delta, ttl))
	if k.fail != nil {
		return 0, k.fail
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	current, found := k.data[tenant+"/"+key]
	sum, err := domain.KVIncrement(current, found, delta)
	if err != nil {
		return 0, err
	}
	if k.data == nil {
		k.data = map[string]string{}
	}
	k.data[tenant+"/"+key] = strconv.FormatInt(sum, 10)
	return sum, nil
}

func (k *recordingKV) SetIf(_ context.Context, tenant, key, value string, cond domain.KVCondition, ttl int) (bool, error) {
	k.note(fmt.Sprintf("setIf %s %s %s %d", tenant, key, value, ttl))
	if k.fail != nil {
		return false, k.fail
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	current, found := k.data[tenant+"/"+key]
	if !cond.Holds(current, found) {
		return false, nil
	}
	if k.data == nil {
		k.data = map[string]string{}
	}
	k.data[tenant+"/"+key] = value
	return true, nil
}

type recordingCodeQ struct {
	mu        sync.Mutex
	published []string
}

func (q *recordingCodeQ) Publish(_ context.Context, tenant, topic string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.published = append(q.published, tenant+" "+topic+" "+string(raw))
	return nil
}

type harness struct {
	pool    *Pool
	kv      *recordingKV
	codeq   *recordingCodeQ
	mu      sync.Mutex
	started []string
	stopped []string
}

func newHarness(t *testing.T, change ...func(*Config)) *harness {
	t.Helper()
	h := &harness{kv: &recordingKV{}, codeq: &recordingCodeQ{}}
	cfg := Config{
		Spare: 2, KV: h.kv, CodeQ: h.codeq,
		MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
		Started: func(how string) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.started = append(h.started, how)
		},
		Stopped: func(reason string) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.stopped = append(h.stopped, reason)
		},
	}
	for _, c := range change {
		c(&cfg)
	}
	pool, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	h.pool = pool
	return h
}

func (h *harness) reasons() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.stopped...)
}

func manifestFor(rt string, memoryMB int) domain.Manifest {
	entry := map[string]string{domain.RuntimeCSJS: "function.js", domain.RuntimeCSWASM: "module.wasm", domain.RuntimeCSPython: "function.py"}[rt]
	return domain.Manifest{
		Schema: "cs.function.script.v1", Runtime: rt, Entry: entry, Handler: "default",
		Limits: domain.ManifestLimits{TimeoutMS: 30000, MemoryMB: memoryMB, MaxConcurrency: 1},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"app:"}, Ops: []string{"get", "set", "del"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 1000},
		},
	}
}

func jsBundle(t *testing.T, memoryMB int, source string) []byte {
	t.Helper()
	manifest, _ := json.Marshal(manifestFor(domain.RuntimeCSJS, memoryMB))
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": manifest})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func pyBundle(t *testing.T, memoryMB int, source string) []byte {
	t.Helper()
	manifest, _ := json.Marshal(manifestFor(domain.RuntimeCSPython, memoryMB))
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.py": []byte(source), "manifest.json": manifest})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func wasmBundle(t *testing.T, memoryMB int, module []byte) []byte {
	t.Helper()
	manifest, _ := json.Marshal(manifestFor(domain.RuntimeCSWASM, memoryMB))
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, f := range []struct {
		name string
		data []byte
	}{{"manifest.json", manifest}, {"module.wasm", module}} {
		if err := tw.WriteHeader(&tar.Header{Name: f.name, Mode: 0o644, Size: int64(len(f.data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(f.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// unhurried is the deadline of an invocation in a test that is not about
// time: a machine busy with other work runs a function many times slower,
// and the function has to end for the reason the test is about before its
// deadline comes.
const unhurried = 2 * time.Minute

func jobFor(tenant string, raw []byte, memoryMB int, timeout time.Duration) Job {
	deadline := time.Now().Add(timeout)
	return Job{
		Bundle:       raw,
		Capabilities: capabilitiesOf(raw),
		Request: domain.InvocationRequest{
			ActivationID: "act-" + tenant, RequestID: "req-" + tenant, Tenant: tenant, Namespace: "default",
			Ref:        domain.Ref{Function: "fn", Version: 1},
			Trigger:    domain.Trigger{Type: "http", Source: map[string]any{"path": "/x"}},
			Principal:  domain.Principal{Sub: "user:1", Roles: []string{"role:app"}},
			Event:      map[string]any{"n": 3},
			DeadlineMS: deadline.UnixMilli(),
		},
		MemoryMB: memoryMB,
		Deadline: deadline,
	}
}

// capabilitiesOf are the capabilities of the manifest of raw, a bundle, as
// the invoker gives them to the pool; none when it has no manifest.
func capabilitiesOf(raw []byte) domain.ManifestCapabilities {
	reader := tar.NewReader(bytes.NewReader(raw))
	for {
		header, err := reader.Next()
		if err != nil {
			return domain.ManifestCapabilities{}
		}
		if header.Name != "manifest.json" {
			continue
		}
		content, err := io.ReadAll(reader)
		if err != nil {
			return domain.ManifestCapabilities{}
		}
		manifest, err := domain.ParseManifest(content)
		if err != nil {
			return domain.ManifestCapabilities{}
		}
		return manifest.Capabilities
	}
}

func (h *harness) run(ctx context.Context, t *testing.T, job Job) runtime.ExecutionOutput {
	t.Helper()
	out, err := h.pool.Execute(ctx, job)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return out
}

// A function runs in a process of its own and still has everything the
// platform gives it: its event and context, its keys, its queues, its
// secrets and its log.
func TestAFunctionRunsInAProcessOfItsOwn(t *testing.T) {
	h := newHarness(t)
	raw := jsBundle(t, 64, `export default function(event, ctx) {
  cs.log.info("started");
  cs.kv.set("app:count", String(event.n + 1), { ttlSeconds: 60 });
  const count = cs.kv.get("app:count");
  cs.codeq.publish("jobs.created", { count: Number(count), tenant: "someone-else" });
  cs.log.warn("done");
  return { statusCode: 201, headers: { "x-tenant": ctx.tenant }, body: JSON.stringify({
    count, secret: cs.env.get("TOKEN"), activation: ctx.activation_id, trigger: ctx.trigger.type, path: ctx.trigger.source.path,
  }) }
}`)
	job := jobFor("acme", raw, 64, 10*time.Second)
	job.Env = map[string]string{"TOKEN": "s3cr3t"}
	out := h.run(t.Context(), t, job)
	if out.Status != "success" || out.Result == nil || out.Result.StatusCode != http.StatusCreated || out.Result.Headers["x-tenant"] != "acme" {
		t.Fatalf("outcome = %s %+v %+v", out.Status, out.Error, out.Result)
	}
	if want := `{"count":"4","secret":"s3cr3t","activation":"act-acme","trigger":"http","path":"/x"}`; out.Result.Body != want {
		t.Fatalf("body = %s", out.Result.Body)
	}
	if out.Runtime != domain.RuntimeCSJS || len(out.Logs) != 2 || out.Logs[0] != `[info] started` || out.Logs[1] != `[warn] done` {
		t.Fatalf("runtime %q, logs %q", out.Runtime, out.Logs)
	}
	// The platform served the function as the tenant of the invocation.
	if calls := strings.Join(h.kv.calls, "; "); calls != `set acme app:count "4" 60; get acme app:count` {
		t.Fatalf("the storage was asked: %s", calls)
	}
	if len(h.codeq.published) != 1 || h.codeq.published[0] != `acme jobs.created {"count":4,"tenant":"someone-else"}` {
		t.Fatalf("published: %q", h.codeq.published)
	}
	// The process was one of the spare ones.
	if len(h.started) != 1 || h.started[0] != StartSpare || len(h.reasons()) != 0 {
		t.Fatalf("started %v, stopped %v", h.started, h.reasons())
	}
}

// What the manifest does not allow is refused in the process as it is inside
// the invoker, and an error of the platform reaches the function with its
// code.
func TestCapabilitiesAndPlatformErrorsCrossTheProcess(t *testing.T) {
	h := newHarness(t)
	h.kv.fail = cserrors.New(cserrors.CSStorageUnavailable, "the storage does not answer")
	raw := jsBundle(t, 64, `export default function() {
  const seen = [];
  try { cs.kv.get("other:key") } catch (e) { seen.push(String(e)) }
  try { cs.kv.get("app:key") } catch (e) { seen.push(String(e)) }
  try { cs.codeq.publish("cs.invoke", {}) } catch (e) { seen.push(String(e)) }
  return { statusCode: 200, body: JSON.stringify(seen) }
}`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	if out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	var seen []string
	if err := json.Unmarshal([]byte(out.Result.Body), &seen); err != nil || len(seen) != 3 {
		t.Fatalf("body = %s", out.Result.Body)
	}
	if !strings.Contains(seen[0], "prefix") || !strings.Contains(seen[1], "CS_STORAGE_UNAVAILABLE: the storage does not answer") || !strings.Contains(strings.ToLower(seen[2]), "topic") {
		t.Fatalf("the function saw %q", seen)
	}
	// Only the allowed key reached the platform.
	if calls := strings.Join(h.kv.calls, "; "); calls != "get acme app:key" {
		t.Fatalf("the storage was asked: %s", calls)
	}
	if len(h.codeq.published) != 0 {
		t.Fatalf("published: %q", h.codeq.published)
	}
}

// The acceptance of the memory limit, per runtime: a function that takes more
// memory than it may is ended with an error that says so, while a function of
// another tenant, running at the same time, finishes as usual.
func TestAFunctionOverItsMemoryLimitEndsAlone(t *testing.T) {
	steady := `export default async function() {
  const mine = new Array(200000).fill(1);
  const until = Date.now() + 400;
  while (Date.now() < until) { mine[0]++ }
  return { statusCode: 200, body: "steady" }
}`
	cases := map[string]struct {
		hungry func(t *testing.T) []byte
		// logged is what the hungry function logged before it was ended.
		logged string
	}{
		"cs-js, grows without end": {func(t *testing.T) []byte {
			return jsBundle(t, 32, `export default function() {
  cs.log.info("before");
  const keep = [];
  for (;;) { keep.push(new Array(100000).fill(7)) }
}`)
		}, `[info] before`},
		"cs-js, one huge allocation": {func(t *testing.T) []byte {
			return jsBundle(t, 32, `export default function() {
  cs.log.info("before");
  const big = new Uint8Array(1 << 30);
  // Held for as long as it takes to write to it.
  for (let i = 0; i < big.length; i += 4096) { big[i] = 1 }
  return { statusCode: 200, body: String(big.length) }
}`)
		}, `[info] before`},
		"cs-wasm": {func(t *testing.T) []byte {
			return wasmBundle(t, 32, wasmmod.Module{Handle: wasmmod.GrowUntilRefused(wasmmod.Trap...)}.Build())
		}, ""},
		"cs-python": {func(t *testing.T) []byte {
			if _, err := exec.LookPath("python3"); err != nil {
				t.Skipf("python3 not on PATH: %v", err)
			}
			if goruntime.GOOS != "linux" {
				t.Skip("only Linux lets a process limit its own memory; elsewhere a cs-python function is not limited")
			}
			return pyBundle(t, 32, `
import sys
def handler(event, ctx):
    sys.stderr.write("before\n")
    keep = []
    while True:
        keep.append(bytearray(1 << 20))
`)
		}, "[error] before"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			hungry := tc.hungry(t)
			h := newHarness(t)
			neighbor := make(chan runtime.ExecutionOutput, 1)
			go func() {
				out, err := h.pool.Execute(context.Background(), jobFor("neighbor", jsBundle(t, 64, steady), 64, unhurried))
				if err != nil {
					out = runtime.ExecutionOutput{Status: "not run", Error: &domain.InvocationError{Message: err.Error()}}
				}
				neighbor <- out
			}()
			// It is ended at its limit, which the outcome says, however long
			// the machine takes to let it grow that far.
			out := h.run(t.Context(), t, jobFor("hungry", hungry, 32, unhurried))
			if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeMemoryLimit || out.ResolvedCode != cserrors.CSRuntimeMemory {
				t.Fatalf("the hungry function = %s %+v (%s), logs %q", out.Status, out.Error, out.ResolvedCode, out.Logs)
			}
			if out.Error.Message != "the function used more memory than its limit of 32 MB" {
				t.Fatalf("message = %q", out.Error.Message)
			}
			// What it logged before is kept.
			if tc.logged != "" && (len(out.Logs) == 0 || out.Logs[0] != tc.logged) {
				t.Fatalf("logs of the hungry function = %q", out.Logs)
			}
			if other := <-neighbor; other.Status != "success" || other.Result == nil || other.Result.Body != "steady" {
				t.Fatalf("the neighbor = %s %+v", other.Status, other.Error)
			}
		})
	}
}

// Memory a function has let go of is not held against it: a function that
// produces garbage far beyond its limit, but keeps little, finishes.
func TestGarbageIsNotHeldAgainstAFunction(t *testing.T) {
	h := newHarness(t)
	raw := jsBundle(t, 32, `export default function() {
  let last = 0;
  // About 240 MB of arrays, one at a time, with a limit of 32.
  for (let i = 0; i < 150; i++) { const a = new Array(100000).fill(i); last = a[99999] }
  return { statusCode: 200, body: String(last) }
}`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 32, 120*time.Second))
	if out.Status != "success" || out.Result.Body != "149" {
		t.Fatalf("outcome = %s %+v, stopped %v", out.Status, out.Error, h.reasons())
	}
}

// A function at its deadline is a timeout, whether the runtime stops it or
// the process has to be ended; and what it logged is kept either way.
func TestAFunctionPastItsDeadlineTimesOut(t *testing.T) {
	h := newHarness(t)
	raw := jsBundle(t, 64, `export default function() { cs.log.info("spinning"); for (;;) {} }`)
	started := time.Now()
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 300*time.Millisecond))
	if out.Status != "timeout" || out.Error == nil || out.Error.Type != "Timeout" || out.ResolvedCode != cserrors.CSRuntimeTimeout {
		t.Fatalf("outcome = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if elapsed := time.Since(started); elapsed > 300*time.Millisecond+deadlineGrace {
		t.Fatalf("the runtime took %v to stop a function with 300 ms", elapsed)
	}
	if len(out.Logs) != 1 || out.Logs[0] != `[info] spinning` || len(h.reasons()) != 0 {
		t.Fatalf("logs %q, stopped %v", out.Logs, h.reasons())
	}

	// A process that does not answer at all is ended after the grace.
	stuck := newHarness(t, func(c *Config) { c.Command = misbehaving(t, "hang") })
	started = time.Now()
	out = stuck.run(t.Context(), t, jobFor("acme", raw, 64, 200*time.Millisecond))
	elapsed := time.Since(started)
	if out.Status != "timeout" || out.Error.Type != "Timeout" || out.ResolvedCode != cserrors.CSRuntimeTimeout {
		t.Fatalf("a process that hangs = %s %+v", out.Status, out.Error)
	}
	if elapsed < 200*time.Millisecond+deadlineGrace || elapsed > 200*time.Millisecond+deadlineGrace+2*time.Second {
		t.Fatalf("the process was ended after %v; the deadline was 200 ms and the grace is %v", elapsed, deadlineGrace)
	}
	if len(out.Logs) != 1 || out.Logs[0] != "[info] took the invocation" || strings.Join(stuck.reasons(), ",") != StoppedTimeout {
		t.Fatalf("logs %q, stopped %v", out.Logs, stuck.reasons())
	}

	// The deadline of the caller's context counts as the function's.
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if out := stuck.run(ctx, t, jobFor("acme", raw, 64, 30*time.Second)); out.Status != "timeout" {
		t.Fatalf("at the deadline of the context = %s %+v", out.Status, out.Error)
	}
}

// When whoever waited goes away, the function is stopped at once.
func TestCancelingStopsTheFunction(t *testing.T) {
	h := newHarness(t)
	raw := jsBundle(t, 64, `export default function() { cs.log.info("spinning"); for (;;) {} }`)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(100*time.Millisecond, cancel)
	started := time.Now()
	out := h.run(ctx, t, jobFor("acme", raw, 64, 30*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "Canceled" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond+cancelGrace {
		t.Fatalf("the function ran for %v after a cancellation at 100 ms", elapsed)
	}
	if len(out.Logs) != 1 || len(h.reasons()) != 0 {
		t.Fatalf("logs %q, stopped %v", out.Logs, h.reasons())
	}

	// A process that does not answer the cancellation is ended.
	stuck := newHarness(t, func(c *Config) { c.Command = misbehaving(t, "hang") })
	ctx, cancel = context.WithCancel(t.Context())
	time.AfterFunc(100*time.Millisecond, cancel)
	started = time.Now()
	out = stuck.run(ctx, t, jobFor("acme", raw, 64, 30*time.Second))
	if out.Status != "error" || out.Error.Type != "Canceled" || strings.Join(stuck.reasons(), ",") != StoppedCanceled {
		t.Fatalf("a process that hangs = %s %+v, stopped %v", out.Status, out.Error, stuck.reasons())
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond+cancelGrace+2*time.Second {
		t.Fatalf("it took %v to end a process that ignored the cancellation", elapsed)
	}
}

// A process that breaks takes only its own invocation with it, and what the
// platform does wrong while serving a function does not take the invoker down.
func TestABrokenProcessOrPlatformCallIsContained(t *testing.T) {
	broken := newHarness(t, func(c *Config) { c.Command = misbehaving(t, "crash") })
	raw := jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
	out := broken.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeCrashed || out.ResolvedCode != cserrors.CSRuntimeException {
		t.Fatalf("a process that breaks = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	// The caller is told that it happened, not what the process printed.
	if strings.Contains(out.Error.Message, "something broke") || len(out.Logs) != 1 || strings.Join(broken.reasons(), ",") != StoppedCrash {
		t.Fatalf("message %q, logs %q, stopped %v", out.Error.Message, out.Logs, broken.reasons())
	}
	// The next invocation gets a process like any other.
	if out := broken.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second)); out.Error.Type != runtime.ErrorTypeCrashed {
		t.Fatalf("the next invocation = %s %+v", out.Status, out.Error)
	}

	h := newHarness(t)
	h.kv.boom = true
	asks := jsBundle(t, 64, `export default function() {
  try { cs.kv.get("app:key") } catch (e) { return { statusCode: 200, body: String(e) } }
  return { statusCode: 200, body: "no error" }
}`)
	out = h.run(t.Context(), t, jobFor("acme", asks, 64, 10*time.Second))
	if out.Status != "success" || !strings.Contains(out.Result.Body, "the platform failed to serve the call") || strings.Contains(out.Result.Body, "driver broke") {
		t.Fatalf("a call the platform panics on = %s %+v %+v", out.Status, out.Error, out.Result)
	}
	h.kv.boom = false
	if out := h.run(t.Context(), t, jobFor("acme", asks, 64, 10*time.Second)); out.Status != "success" || out.Result.Body != "no error" {
		t.Fatalf("the invocation after it = %s %+v", out.Status, out.Result)
	}
}

// A spare process that died while it waited costs nothing but itself.
func TestADeadSpareIsReplaced(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare = 1 })
	spare := <-h.pool.spares
	killGroup(spare.cmd.Process.Pid)
	<-spare.exited
	h.pool.spares <- spare

	raw := jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
	if out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second)); out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	// And the pool goes back to having one ready.
	deadline := time.Now().Add(10 * time.Second)
	for len(h.pool.spares) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("no spare process was started again")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// With no spare ready, an invocation starts its own process, and the pool
// says so.
func TestInvocationsBeyondTheSparesStartTheirOwn(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare = 1 })
	raw := jsBundle(t, 64, `export default function() {
  const until = Date.now() + 200; while (Date.now() < until) {}
  return { statusCode: 200, body: "ok" }
}`)
	const callers = 6
	var wg sync.WaitGroup
	results := make([]runtime.ExecutionOutput, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], _ = h.pool.Execute(context.Background(), jobFor(fmt.Sprintf("t%d", i), raw, 64, 20*time.Second))
		}()
	}
	wg.Wait()
	for i, out := range results {
		if out.Status != "success" {
			t.Fatalf("caller %d = %s %+v", i, out.Status, out.Error)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	onDemand := 0
	for _, how := range h.started {
		if how == StartOnDemand {
			onDemand++
		}
	}
	if len(h.started) != callers || onDemand == 0 {
		t.Fatalf("%d processes taken, %d of them started on demand, with one spare and %d callers at once", len(h.started), onDemand, callers)
	}
}

// A program that is not a process for functions is found out when the pool
// starts, and a process for functions cannot start a pool.
func TestAPoolNeedsAProgramThatRunsFunctions(t *testing.T) {
	if _, err := New(Config{Command: []string{"/usr/bin/true"}}); err == nil || !strings.Contains(err.Error(), "did not come up") {
		t.Fatalf("New with a program that exits = %v", err)
	}
	if _, err := New(Config{Command: []string{"/nonexistent/program"}}); err == nil {
		t.Fatal("New with a program that does not exist succeeded")
	}
	t.Setenv(EnvMarker, "1")
	if _, err := New(Config{}); err == nil || !strings.Contains(err.Error(), "cannot start others") {
		t.Fatalf("New inside a process for functions = %v", err)
	}
}

// A function's process gets none of the invoker's environment but what it
// needs to find programs and write temporary files.
func TestTheEnvironmentOfTheInvokerStaysBehind(t *testing.T) {
	t.Setenv("CS_CODEQ_CREDENTIAL", "the-installation-key")
	// What a process started by the pool finds in its environment.
	h := newHarness(t, func(c *Config) { c.Command = misbehaving(t, "env") })
	raw := jsBundle(t, 64, `export default function() {}`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	found := strings.Join(out.Logs, "\n")
	if out.Status != "success" || !strings.Contains(found, EnvMarker+"=1") || !strings.Contains(found, "PATH=") {
		t.Fatalf("the process reported %s and the environment %q", out.Status, out.Logs)
	}
	if strings.Contains(found, "CS_CODEQ_CREDENTIAL") || strings.Contains(found, "the-installation-key") {
		t.Fatalf("the invoker's credential is in the environment of a function's process: %q", out.Logs)
	}

	t.Setenv("PATH", "/usr/bin:/bin")
	env := childEnvironment()
	joined := strings.Join(env, "\n")
	if strings.Contains(joined, "CS_CODEQ_CREDENTIAL") || strings.Contains(joined, "the-installation-key") {
		t.Fatalf("the environment of a function's process: %q", env)
	}
	for _, want := range []string{EnvMarker + "=1", "GOMAXPROCS=2", "PATH=/usr/bin:/bin"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("%q is missing from %q", want, env)
		}
	}
}

// The system ends a process that used its processor time, and the pool calls
// that by its name.
func TestTheSystemEndsAProcessAtItsProcessorTime(t *testing.T) {
	command := misbehaving(t, "burn")
	cmd := exec.Command(command[0], command[1:]...)
	stderr := &headBuffer{max: 1024}
	cmd.Stderr = stderr
	started := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w := &process{cmd: cmd, stderr: stderr, exited: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(w.exited)
	}()
	select {
	case <-w.exited:
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("a process limited to one second of processor time still ran after twenty")
	}
	used := cmd.ProcessState.UserTime() + cmd.ProcessState.SystemTime()
	if used < 900*time.Millisecond || used > 4*time.Second || cmd.ProcessState.ExitCode() != exitCPU {
		t.Fatalf("the process ended after %v of processor time (%v of wall time): %v", used, time.Since(started), cmd.ProcessState)
	}
	if got := w.verdict(); got != StoppedCPU {
		t.Fatalf("verdict = %q", got)
	}
}

// What the Go runtime prints when the system refuses it memory is read as the
// memory limit. Other ways to die are not.
func TestTheLastWordsOfAProcessOutOfMemory(t *testing.T) {
	for text, want := range map[string]bool{
		"fatal error: runtime: out of memory\n\ngoroutine 1 [running]:":                 true,
		"fatal error: runtime: cannot allocate memory":                                  true,
		"runtime/cgo: pthread_create failed: Resource temporarily unavailable\nSIGABRT": false,
		"panic: runtime error: index out of range [3] with length 2":                    false,
		"": false,
	} {
		if got := memoryDeath(text); got != want {
			t.Errorf("memoryDeath(%q) = %v, want %v", text, got, want)
		}
	}
}

func TestOutcomesOfProcessesThatGaveNone(t *testing.T) {
	job := Job{MemoryMB: 48}
	for reason, want := range map[string]struct {
		status, errType string
		code            cserrors.Code
	}{
		StoppedTimeout:  {"timeout", "Timeout", cserrors.CSRuntimeTimeout},
		StoppedCanceled: {"error", "Canceled", cserrors.CSRuntimeException},
		StoppedMemory:   {"error", runtime.ErrorTypeMemoryLimit, cserrors.CSRuntimeMemory},
		StoppedCPU:      {"error", runtime.ErrorTypeCPULimit, cserrors.CSRuntimeException},
		StoppedStack:    {"error", runtime.ErrorTypeStackOverflow, cserrors.CSRuntimeException},
		StoppedCrash:    {"error", runtime.ErrorTypeCrashed, cserrors.CSRuntimeException},
	} {
		out := stopped(reason, job, 7)
		if out.Status != want.status || out.Error == nil || out.Error.Type != want.errType || out.ResolvedCode != want.code || out.Error.Message == "" {
			t.Fatalf("%s = %s %+v (%s)", reason, out.Status, out.Error, out.ResolvedCode)
		}
	}
	if msg := stopped(StoppedMemory, job, 7).Error.Message; !strings.Contains(msg, "48 MB") {
		t.Fatalf("memory message = %q", msg)
	}
	if msg := stopped(StoppedCPU, job, 7).Error.Message; !strings.Contains(msg, "7 seconds") {
		t.Fatalf("processor message = %q", msg)
	}
}

func TestFramesRoundTripAndAreBounded(t *testing.T) {
	var buf bytes.Buffer
	if err := writeFrame(&buf, frameLog, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(&buf, frameCall, callMessage{ID: 7, Op: opKVGet, Key: "k"}); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(&buf)
	kind, payload, err := readFrame(r, maxFrameBytes)
	if err != nil || kind != frameLog || string(payload) != "hello" {
		t.Fatalf("first frame = %q %q %v", kind, payload, err)
	}
	kind, payload, err = readFrame(r, maxFrameBytes)
	var call callMessage
	if err != nil || kind != frameCall || json.Unmarshal(payload, &call) != nil || call.ID != 7 || call.Key != "k" {
		t.Fatalf("second frame = %q %q %v", kind, payload, err)
	}
	if _, _, err := readFrame(r, maxFrameBytes); err == nil {
		t.Fatal("a frame was read from nothing")
	}
	// A length beyond the bound is refused before anything is allocated.
	huge := bufio.NewReader(bytes.NewReader([]byte{frameLog, 0xff, 0xff, 0xff, 0xff}))
	if _, _, err := readFrame(huge, maxFrameBytes); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("a frame of 4 GiB = %v", err)
	}
	// The invoker takes less from a process than it gives it.
	answer := bufio.NewReader(bytes.NewReader([]byte{frameDone, 0x04, 0x00, 0x00, 0x01}))
	if _, _, err := readFrame(answer, maxAnswerBytes); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("an answer of 64 MiB and a byte = %v", err)
	}
	// A frame cut short is an error, not a short frame.
	short := bufio.NewReader(bytes.NewReader([]byte{frameLog, 0, 0, 0, 9, 'a'}))
	if _, _, err := readFrame(short, maxFrameBytes); !errors.Is(err, bufio.ErrBufferFull) && err == nil {
		t.Fatalf("a frame cut short = %v", err)
	}
}

// The tenant's egress policy goes with the invocation.
func TestTheEgressPolicyCrossesTheProcess(t *testing.T) {
	h := newHarness(t)
	raw := jsBundle(t, 64, `export default async function() {
  try { await cs.http.fetch("https://example.com/") } catch (e) { return { statusCode: 200, body: String(e) } }
  return { statusCode: 200, body: "fetched" }
}`)
	job := jobFor("acme", raw, 64, 10*time.Second)
	job.Egress = &egress.Policy{DefaultDeny: true}
	out := h.run(t.Context(), t, job)
	if out.Status != "success" || !strings.Contains(out.Result.Body, string(cserrors.CSEgressDenied)) {
		t.Fatalf("with a policy that denies everything = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}

// The hosts of the gateway go with the invocation: the function's requests
// carry its activation to them, and to no other host.
func TestTheGatewayHostsCrossTheProcess(t *testing.T) {
	seen := make(chan string, 1)
	gateway := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get(observability.ParentActivationHeader)
	}))
	defer gateway.Close()
	source := `export default function(event) { cs.http.fetch(event.url); return { statusCode: 200 } }`
	manifest := manifestFor(domain.RuntimeCSJS, 64)
	manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
	manifestRaw, _ := json.Marshal(manifest)
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": manifestRaw})
	if err != nil {
		t.Fatal(err)
	}
	for hosts, want := range map[string]string{"127.0.0.1": "act-acme", "": ""} {
		h := newHarness(t, func(c *Config) {
			c.AllowPrivateHosts = true // the test server listens on loopback
			if hosts != "" {
				c.ParentActivationHosts = []string{hosts}
			}
		})
		job := jobFor("acme", raw, 64, 10*time.Second)
		job.Request.Event = map[string]any{"url": gateway.URL}
		if out := h.run(t.Context(), t, job); out.Status != "success" {
			t.Fatalf("outcome = %s %+v", out.Status, out.Error)
		}
		if got := <-seen; got != want {
			t.Fatalf("with gateway hosts %q the request carried %q, want %q", hosts, got, want)
		}
	}
}

// starts returns how the invocations so far came by their processes.
func (h *harness) starts() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.started...)
}

func (h *harness) keptNow() int {
	return h.pool.kept.size()
}

func named(function string, job Job) Job {
	job.Function = function
	return job
}

// A process that answered runs the next invocation of the same function, and
// of no other. Nothing of one invocation is left for the next to find.
func TestAProcessIsKeptForItsFunctionOnly(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 4 })
	raw := jsBundle(t, 64, `export default function(event, ctx) {
  globalThis.runs = (globalThis.runs || 0) + 1;
  return { statusCode: 200, body: [globalThis.runs, event.n, cs.env.get("TOKEN"), ctx.tenant, ctx.activation_id].join(" ") }
}`)
	for i, token := range []string{"first", "second", "third"} {
		job := named("acme/fn@1", jobFor("acme", raw, 64, 10*time.Second))
		job.Request.Event = map[string]any{"n": i}
		job.Request.ActivationID = fmt.Sprintf("act-%d", i)
		job.Env = map[string]string{"TOKEN": token}
		out := h.run(t.Context(), t, job)
		// Its own event, its own secrets, its own activation, and a state
		// that starts over.
		if want := fmt.Sprintf("1 %d %s acme act-%d", i, token, i); out.Status != "success" || out.Result.Body != want {
			t.Fatalf("run %d = %s %+v %+v, want %q", i, out.Status, out.Error, out.Result, want)
		}
	}
	if got := strings.Join(h.starts(), ","); got != "spare,kept,kept" {
		t.Fatalf("the three runs of one function started as %s", got)
	}

	// The same code as another tenant's function is another function.
	other := named("globex/fn@1", jobFor("globex", raw, 64, 10*time.Second))
	if out := h.run(t.Context(), t, other); out.Status != "success" || !strings.Contains(out.Result.Body, " globex ") {
		t.Fatalf("the other tenant's run = %s %+v %+v", out.Status, out.Error, out.Result)
	}
	if last := h.starts()[3]; last == StartKept {
		t.Fatal("a process that ran one tenant's function ran another's")
	}
	// So is another version of the same function.
	if h.run(t.Context(), t, named("acme/fn@2", jobFor("acme", raw, 64, 10*time.Second))); h.starts()[4] == StartKept {
		t.Fatal("a process that ran one version ran another")
	}
	// And a job that names no function shares with nobody, itself included.
	h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	if starts := h.starts(); starts[5] == StartKept || starts[6] == StartKept {
		t.Fatalf("jobs without a function shared a process: %v", starts)
	}
	if h.keptNow() != 3 {
		t.Fatalf("%d processes are kept for three functions", h.keptNow())
	}
}

// A process whose function was stopped runs nothing more; one whose function
// failed by itself does.
func TestOnlyAProcessThatAnsweredIsKept(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 8 })
	ok := `export default function() { return { statusCode: 200, body: "ok" } }`
	for name, tc := range map[string]struct {
		source  string
		memory  int
		timeout time.Duration
		cancel  time.Duration
		kept    bool
	}{
		"success":                           {ok, 64, 10 * time.Second, 0, true},
		"an exception":                      {`export default function() { throw new Error("boom") }`, 64, 10 * time.Second, 0, true},
		"an exception that names a timeout": {`export default function() { throw new Error("payment gateway timeout") }`, 64, 10 * time.Second, 0, true},
		"a stack overflow":                  {`export default function() { function f(){ return f() } return f() }`, 64, 10 * time.Second, 0, true},
		"a timeout":                         {`export default function() { for (;;) {} }`, 64, 200 * time.Millisecond, 0, false},
		"a cancellation":                    {`export default function() { for (;;) {} }`, 64, 10 * time.Second, 100 * time.Millisecond, false},
		"the memory limit":                  {`export default function() { const keep = []; for (;;) { keep.push(new Array(100000).fill(7)) } }`, 32, 20 * time.Second, 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			function := "acme/" + name
			raw := jsBundle(t, tc.memory, tc.source)
			ctx := t.Context()
			if tc.cancel > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				time.AfterFunc(tc.cancel, cancel)
			}
			before := len(h.starts())
			h.run(ctx, t, named(function, jobFor("acme", raw, tc.memory, tc.timeout)))
			// The next invocation of the same function, whatever its code
			// does now.
			h.run(t.Context(), t, named(function, jobFor("acme", jsBundle(t, tc.memory, ok), tc.memory, 10*time.Second)))
			if got := h.starts()[before+1] == StartKept; got != tc.kept {
				t.Fatalf("after %s the next run started as %s", name, h.starts()[before+1])
			}
		})
	}
}

// The kept processes are bounded in number, in how long they wait and in how
// much they run, and one that died while it waited costs nothing.
func TestKeptProcessesAreBoundedAndRetired(t *testing.T) {
	raw := jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
	job := func(function string) Job { return named(function, jobFor("acme", raw, 64, 10*time.Second)) }

	// In number: the one that waited longest makes room.
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 2 })
	for _, function := range []string{"f1", "f2", "f3"} {
		h.run(t.Context(), t, job(function))
		time.Sleep(5 * time.Millisecond)
	}
	if h.keptNow() != 2 {
		t.Fatalf("%d processes kept with a limit of 2", h.keptNow())
	}
	h.run(t.Context(), t, job("f3"))
	h.run(t.Context(), t, job("f1"))
	if starts := h.starts(); starts[3] != StartKept || starts[4] == StartKept {
		t.Fatalf("after f1, f2, f3 the runs of f3 and f1 started as %v", starts[3:])
	}

	// In how much they run.
	h = newHarness(t, func(c *Config) { c.Spare, c.Keep, c.MaxUses = 1, 4, 2 })
	for range 3 {
		h.run(t.Context(), t, job("f"))
	}
	if starts := h.starts(); starts[1] != StartKept || starts[2] == StartKept {
		t.Fatalf("with two uses a process, three runs started as %v", starts)
	}

	// In how long they wait.
	h = newHarness(t, func(c *Config) { c.Spare, c.Keep, c.KeptIdle = 1, 4, 100*time.Millisecond })
	h.run(t.Context(), t, job("f"))
	deadline := time.Now().Add(5 * time.Second)
	for h.keptNow() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("a process that waited fifty times its idle limit is still kept")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if h.run(t.Context(), t, job("f")); h.starts()[1] == StartKept {
		t.Fatal("the run after the idle limit got the retired process")
	}

	// One that died while it waited is passed over.
	h = newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 4 })
	h.run(t.Context(), t, job("f"))
	waiting := h.pool.kept.first("f")
	killGroup(waiting.cmd.Process.Pid)
	<-waiting.exited
	if out := h.run(t.Context(), t, job("f")); out.Status != "success" || h.starts()[1] == StartKept {
		t.Fatalf("after the kept process died: %s %+v, started as %s", out.Status, out.Error, h.starts()[1])
	}

	// With nothing kept, every invocation gets a process nothing ran in.
	h = newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 0 })
	h.run(t.Context(), t, job("f"))
	h.run(t.Context(), t, job("f"))
	if starts := h.starts(); starts[0] == StartKept || starts[1] == StartKept || h.keptNow() != 0 {
		t.Fatalf("with keep 0 the runs started as %v and %d processes are kept", starts, h.keptNow())
	}

	// Closing the pool ends the ones that wait.
	h = newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 4 })
	h.run(t.Context(), t, job("f"))
	waiting = h.pool.kept.first("f")
	h.pool.Close()
	select {
	case <-waiting.exited:
	case <-time.After(5 * time.Second):
		t.Fatal("a kept process outlived its pool")
	}
}

// Several invocations of one function at once each have a process, and the
// next round finds them all waiting.
func TestConcurrentInvocationsEachKeepAProcess(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 2, 16 })
	raw := jsBundle(t, 64, `export default function() {
  const until = Date.now() + 150; while (Date.now() < until) {}
  return { statusCode: 200, body: "ok" }
}`)
	const callers = 6
	round := func() {
		var wg sync.WaitGroup
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if out, err := h.pool.Execute(context.Background(), named("acme/fn@1", jobFor("acme", raw, 64, 20*time.Second))); err != nil || out.Status != "success" {
					t.Errorf("Execute = %s %+v, %v", out.Status, out.Error, err)
				}
			}()
		}
		wg.Wait()
	}
	round()
	if h.keptNow() != callers {
		t.Fatalf("%d processes kept after %d invocations at once", h.keptNow(), callers)
	}
	round()
	for i, how := range h.starts()[callers:] {
		if how != StartKept {
			t.Fatalf("invocation %d of the second round started as %s", i, how)
		}
	}
}

// What earlier invocations left uncollected in a kept process is not held
// against the later ones.
func TestGarbageOfEarlierRunsIsNotHeldAgainstLaterOnes(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 2 })
	raw := jsBundle(t, 32, `export default function() {
  let last = 0;
  // About 48 MB of arrays, one at a time, with a limit of 32.
  for (let i = 0; i < 30; i++) { const a = new Array(100000).fill(i); last = a[99999] }
  return { statusCode: 200, body: String(last) }
}`)
	for i := range 6 {
		out := h.run(t.Context(), t, named("acme/fn@1", jobFor("acme", raw, 32, 60*time.Second)))
		if out.Status != "success" || out.Result.Body != "29" {
			t.Fatalf("run %d in the same process = %s %+v, stopped %v", i, out.Status, out.Error, h.reasons())
		}
	}
	if got := strings.Join(h.starts(), ","); got != "spare,kept,kept,kept,kept,kept" {
		t.Fatalf("the runs started as %s", got)
	}
}

// The invoker keeps to the log limit on its own account, whatever the process
// sends.
func TestTheInvokerBoundsTheLogOfAProcess(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Command = misbehaving(t, "flood")
		c.MaxLogBytes = 10_000
	})
	raw := jsBundle(t, 64, `export default function() {}`)
	out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second))
	size := 0
	for _, line := range out.Logs {
		size += len(line)
	}
	if out.Status != "success" || !out.Truncated || size > 10_000 || len(out.Logs) != 10 {
		t.Fatalf("a process that logged 100 000 bytes: %s, truncated=%v, %d bytes in %d lines kept", out.Status, out.Truncated, size, len(out.Logs))
	}
}

// What a function's process starts cannot talk to the invoker in its place:
// the Python interpreter does not get the pipes. It gets its standard streams
// and the two ends of its bridge to the process, 3 and 4, which the process
// serves: a function that writes on them talks to the process, not to the
// invoker. No other descriptor it holds is a pipe or a socket; one that the
// interpreter's own libraries open, a file, is no way to the invoker, nor is
// the kqueue on which an interpreter waits for the end of the process that
// started it, where the system does not end it: the system says a kqueue is a
// pipe, and only a kqueue takes the call of one.
func TestTheInterpreterDoesNotGetThePipes(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	h := newHarness(t, func(c *Config) { c.Keep = 2 })
	raw := pyBundle(t, 64, `
import json, os, select, stat, cs
def kqueue(fd):
    try:
        queue = select.kqueue.fromfd(os.dup(fd))
    except (AttributeError, OSError):
        return False
    try:
        queue.control(None, 0, 0)
        return True
    except OSError:
        return False
    finally:
        queue.close()
def handler(event, ctx):
    found = []
    for fd in range(3, 256):
        try:
            mode = os.fstat(fd).st_mode
        except OSError:
            continue
        kind = "kqueue" if kqueue(fd) else "pipe" if stat.S_ISFIFO(mode) else "socket" if stat.S_ISSOCK(mode) else "file" if stat.S_ISREG(mode) else "other"
        try:
            target = os.readlink("/proc/self/fd/%d" % fd)
        except Exception:
            target = ""
        found.append({"fd": fd, "kind": kind, "target": target})
    cs.log.info("over the bridge")
    return {"statusCode": 200, "headers": {}, "body": json.dumps(found)}
`)
	// The second run is in the interpreter of the first, which the process
	// keeps, and holds no more than it did.
	for i := range 2 {
		out := h.run(t.Context(), t, named("acme/fn@1", jobFor("acme", raw, 64, 20*time.Second)))
		if out.Status != "success" || out.Result == nil || len(out.Logs) != 1 || out.Logs[0] != "[info] over the bridge" {
			t.Fatalf("the interpreter = %s %+v %+v %q", out.Status, out.Error, out.Result, out.Logs)
		}
		var found []struct {
			FD     int    `json:"fd"`
			Kind   string `json:"kind"`
			Target string `json:"target"`
		}
		if err := json.Unmarshal([]byte(out.Result.Body), &found); err != nil {
			t.Fatalf("the body %q: %v", out.Result.Body, err)
		}
		bridge := 0
		for _, d := range found {
			switch {
			case (d.FD == 3 || d.FD == 4) && d.Kind == "pipe":
				bridge++
			case d.Kind == "pipe" || d.Kind == "socket":
				t.Errorf("run %d: the interpreter holds descriptor %d, a %s (%s), beyond its bridge: %s", i, d.FD, d.Kind, d.Target, out.Result.Body)
			}
		}
		if bridge != 2 {
			t.Errorf("run %d: the interpreter holds %d ends of its bridge at 3 and 4, want 2: %s", i, bridge, out.Result.Body)
		}
	}
	if starts := h.starts(); len(starts) != 2 || starts[1] != StartKept {
		t.Fatalf("the two runs started as %v", starts)
	}
}

// The limit is the one of the invocation, which is the version's, and not
// the manifest's when they differ; and it is where the function is ended,
// not somewhere beyond.
func TestTheMemoryLimitIsTheInvocationsAndIsKept(t *testing.T) {
	// About twice 32 MB, held for a while, then an answer.
	holds := `export default function() {
  const keep = [];
  for (let i = 0; i < 40; i++) { keep.push(new Array(100000).fill(i)) }
  const until = Date.now() + 400; while (Date.now() < until) { keep[0][0]++ }
  return { statusCode: 200, body: String(keep.length) }
}`
	h := newHarness(t)
	// The manifest allows 512 MB, the invocation 32.
	out := h.run(t.Context(), t, jobFor("acme", jsBundle(t, 512, holds), 32, unhurried))
	if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeMemoryLimit {
		t.Fatalf("a function that holds twice its 32 MB = %s %+v %+v", out.Status, out.Error, out.Result)
	}
	// With room for it, the same function answers.
	if out := h.run(t.Context(), t, jobFor("acme", jsBundle(t, 16, holds), 256, unhurried)); out.Status != "success" || out.Result.Body != "40" {
		t.Fatalf("the same function with 256 MB = %s %+v", out.Status, out.Error)
	}
}

// A process that is alive but no longer listens takes no invocation, and the
// invocation goes to another process instead of failing.
func TestAProcessThatDoesNotListenIsPassedOver(t *testing.T) {
	deaf := newHarness(t, func(c *Config) { c.Command, c.Spare = misbehaving(t, "deaf"), 1 })
	h := newHarness(t, func(c *Config) { c.Spare = 1 })
	// The pool's own spare steps aside for the deaf one.
	aside := <-h.pool.spares
	defer aside.stop()
	stray := <-deaf.pool.spares
	h.pool.spares <- stray

	raw := jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
	out, err := h.pool.Execute(t.Context(), named("acme/fn@1", jobFor("acme", raw, 64, 10*time.Second)))
	if err != nil || out.Status != "success" || out.Result.Body != "ok" {
		t.Fatalf("Execute = %s %+v, %v", out.Status, out.Error, err)
	}
	select {
	case <-stray.exited:
	case <-time.After(5 * time.Second):
		t.Fatal("the process that did not listen was not ended")
	}
	if starts := h.starts(); len(starts) != 1 {
		t.Fatalf("the invocation was counted as started %d times: %v", len(starts), starts)
	}
}

// A spare that an invocation took is replaced, so that the next function
// without a process of its own finds one ready.
func TestATakenSpareIsReplaced(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 0 })
	raw := jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
	deadline := time.Now().Add(10 * time.Second)
	for len(h.pool.spares) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the pool never had its spare")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Twice: the first replacement may come from the pool's start.
	for i := range 2 {
		if out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second)); out.Status != "success" || h.starts()[i] != StartSpare {
			t.Fatalf("invocation %d = %s, started as %v", i, out.Status, h.starts())
		}
		deadline = time.Now().Add(10 * time.Second)
		for len(h.pool.spares) < 1 {
			if time.Now().After(deadline) {
				t.Fatalf("the spare invocation %d took was not replaced", i)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// A process whose invocation ends after its pool was closed is not kept: no
// one would end it.
func TestAClosedPoolKeepsNothing(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 4 })
	raw := jsBundle(t, 64, `export default function() {
  const until = Date.now() + 400; while (Date.now() < until) {}
  return { statusCode: 200, body: "ok" }
}`)
	done := make(chan runtime.ExecutionOutput, 1)
	go func() {
		out, _ := h.pool.Execute(context.Background(), named("acme/fn@1", jobFor("acme", raw, 64, 10*time.Second)))
		done <- out
	}()
	time.Sleep(150 * time.Millisecond)
	h.pool.Close()
	if out := <-done; out.Status != "success" {
		t.Fatalf("the invocation in progress when the pool closed = %s %+v", out.Status, out.Error)
	}
	if h.keptNow() != 0 {
		t.Fatalf("%d processes kept by a closed pool", h.keptNow())
	}
}

// A function cannot reach the pipes between the invoker and the processes of
// functions, nor the environment of the invoker, through /proc: the Go
// processes are closed to other processes of the same user.
func TestAFunctionCannotReachThePlatformThroughProc(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("/proc is Linux's")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	h := newHarness(t)
	raw := pyBundle(t, 64, `
import json, os
def handler(event, ctx):
    parent = os.getppid()
    invoker = int(open("/proc/%d/stat" % parent).read().rsplit(")", 1)[1].split()[1])
    tried = {}
    for name, path, flags in (
        ("write to the pipe of its process", "/proc/%d/fd/4" % parent, os.O_WRONLY),
        ("read the pipe of its process", "/proc/%d/fd/3" % parent, os.O_RDONLY),
        ("read the environment of its process", "/proc/%d/environ" % parent, os.O_RDONLY),
        ("read the environment of the invoker", "/proc/%d/environ" % invoker, os.O_RDONLY),
        ("list the files of the invoker", "/proc/%d/fd" % invoker, os.O_RDONLY if os.geteuid() != 0 else -1),
    ):
        if flags < 0:
            # Root reads every directory; the server runs as a user.
            tried[name] = "PermissionError"
            continue
        try:
            fd = os.open(path, flags)
            os.close(fd)
            tried[name] = "opened"
        except OSError as e:
            tried[name] = type(e).__name__
    return {"statusCode": 200, "headers": {}, "body": json.dumps(tried)}
`)
	out := h.run(t.Context(), t, named("acme/py@1", jobFor("acme", raw, 64, 20*time.Second)))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v, logs %q", out.Status, out.Error, out.Logs)
	}
	var tried map[string]string
	if err := json.Unmarshal([]byte(out.Result.Body), &tried); err != nil || len(tried) != 5 {
		t.Fatalf("body = %s", out.Result.Body)
	}
	for what, result := range tried {
		if result == "opened" {
			t.Errorf("a function could %s", what)
		}
	}
}

// What a function asks of the platform ends with the invocation, so that a
// call the platform cannot finish does not hold the invoker past the deadline.
func TestPlatformCallsEndAtTheDeadline(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.KV = &stuckKV{} })
	raw := jsBundle(t, 64, `export default function() { cs.kv.get("app:x"); return { statusCode: 200 } }`)
	started := time.Now()
	done := make(chan runtime.ExecutionOutput, 1)
	go func() {
		out, _ := h.pool.Execute(context.Background(), jobFor("acme", raw, 64, 500*time.Millisecond))
		done <- out
	}()
	select {
	case out := <-done:
		if out.Status != "timeout" {
			t.Fatalf("outcome = %s %+v", out.Status, out.Error)
		}
		if took := time.Since(started); took > 500*time.Millisecond+deadlineGrace+2*time.Second {
			t.Fatalf("the invocation took %v with a deadline of 500 ms", took)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the invocation did not end while a call of its function was stuck")
	}
}

type stuckKV struct{ recordingKV }

func (*stuckKV) Get(ctx context.Context, _, _ string) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

// A process cannot grow the invoker with lines of nothing.
func TestEmptyLogLinesAreBounded(t *testing.T) {
	r, w := io.Pipe()
	go func() {
		for range 100_000 {
			_ = writeFrame(w, frameLog, nil)
		}
		_ = writeJSON(w, frameDone, doneMessage{})
		_ = w.Close()
	}()
	end := (&Pool{cfg: Config{MaxLogBytes: 1024}}).serve(context.Background(), &process{reader: bufio.NewReader(r)}, Job{})
	if len(end.logs) > 1024 || !end.truncated {
		t.Fatalf("%d empty lines kept with a log limit of 1024 bytes, truncated=%v", len(end.logs), end.truncated)
	}
}

// An invocation whose deadline passed before it had a process does not run.
func TestAnInvocationPastItsDeadlineDoesNotRun(t *testing.T) {
	h := newHarness(t)
	raw := jsBundle(t, 64, `export default function() { cs.kv.set("app:ran", "yes"); return { statusCode: 200 } }`)
	job := jobFor("acme", raw, 64, time.Second)
	job.Deadline = time.Now().Add(-time.Millisecond)
	out, err := h.pool.Execute(t.Context(), job)
	if err != nil || out.Status != "timeout" || out.Error == nil || out.Error.Type != "Timeout" {
		t.Fatalf("Execute = %s %+v, %v", out.Status, out.Error, err)
	}
	if len(h.kv.calls) != 0 || len(h.starts()) != 0 {
		t.Fatalf("the function ran: calls %v, starts %v", h.kv.calls, h.starts())
	}
	// The process it took waits for the next invocation.
	if out := h.run(t.Context(), t, jobFor("acme", raw, 64, 10*time.Second)); out.Status != "success" {
		t.Fatalf("the next invocation = %s %+v", out.Status, out.Error)
	}
}

// In a process that ran the function before, the memory of an invocation is
// measured from its own start: a large request is the platform's, and what an
// earlier invocation left is not the next one's.
func TestAKeptProcessMeasuresEachInvocationFromItsStart(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 2 })
	raw := jsBundle(t, 16, `export default function(event) {
  return { statusCode: 200, body: String((event.blob || "").length) }
}`)
	// A request larger than the 16 MB of the function: the platform's to
	// hold, not the function's.
	small, big := "x", strings.Repeat("y", 20<<20)
	for i, blob := range []string{small, big, small, big} {
		// Each invocation has a deadline of its own.
		job := named("acme/fn@1", jobFor("acme", raw, 16, unhurried))
		job.Request.Event = map[string]any{"blob": blob}
		out := h.run(t.Context(), t, job)
		if out.Status != "success" {
			t.Fatalf("invocation %d = %s %+v, stopped %v", i, out.Status, out.Error, h.reasons())
		}
	}
	if got := strings.Join(h.starts(), ","); got != "spare,kept,kept,kept" {
		t.Fatalf("the invocations started as %s", got)
	}
}
