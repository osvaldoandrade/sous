//go:build unix

package worker

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	goruntime "runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
)

// skipWithoutIsolation skips a test whose interpreter this system could not
// put in namespaces of its own, as out says, unless
// SOUS_REQUIRE_PYTHON_ISOLATION says that it must.
func skipWithoutIsolation(t *testing.T, out runtime.ExecutionOutput) {
	t.Helper()
	if out.Error != nil && out.Error.Type == python.ErrorTypeIsolationUnavailable && os.Getenv("SOUS_REQUIRE_PYTHON_ISOLATION") == "" {
		t.Skipf("this system cannot run a cs-python interpreter in namespaces of its own: %s", out.Error.Message)
	}
}

// A cs-python function in a process of its own makes its host calls through
// the process, which serves its bridge, and the invoker, which checks each
// again against the manifest: a call the manifest does not allow fails with
// CS_RUNTIME_CAPABILITY_DENIED and reaches no service, and one it allows is
// carried out.
func TestTheCallsOfAPythonFunctionInItsProcessAreChecked(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	manifest := manifestFor(domain.RuntimeCSPython, 64)
	manifest.Capabilities.KV.Ops = []string{domain.KVOpGet}
	manifest.Capabilities.Invoke = &domain.ManifestInvokeCaps{Functions: []string{"billing/charge"}}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, "function.py": []byte(`
import cs
def handler(event, ctx):
    refused = {}
    for name, call in (
        ("a key outside the prefixes", lambda: cs.kv.get("other:a")),
        ("an op the manifest does not grant", lambda: cs.kv.set("app:a", 1)),
        ("a topic the manifest does not list", lambda: cs.codeq.publish("orders", {})),
        ("a topic of the platform", lambda: cs.codeq.publish("cs.invoke", {})),
        ("a function the manifest does not list", lambda: cs.invoke("refund@prod")),
        ("a heartbeat outside a Cadence activity", lambda: cs.cadence.heartbeat()),
    ):
        try:
            call()
            refused[name] = "allowed"
        except cs.HostError as e:
            refused[name] = e.code
    cs.kv.get("app:a")
    cs.codeq.publish("jobs.made", {"n": 1})
    return {"refused": refused, "called": cs.invoke("billing/charge")["statusCode"]}
`)})
	if err != nil {
		t.Fatal(err)
	}
	invoker := &waitingInvoker{result: domain.InvocationResult{ActivationID: "act-callee", Status: "success", Result: &domain.FunctionResponse{StatusCode: 201}}}
	h := newHarness(t, func(c *Config) { c.Invoker = invoker })
	out := h.run(t.Context(), t, jobFor("acme", b, 64, 20*time.Second))
	if out.Status != "success" || out.Result == nil {
		t.Fatalf("outcome = %s %+v, logs %q", out.Status, out.Error, out.Logs)
	}
	var got struct {
		Refused map[string]string `json:"refused"`
		Called  int               `json:"called"`
	}
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	for name, code := range got.Refused {
		if code != string(cserrors.CSRuntimeCapDenied) {
			t.Errorf("%s: %s", name, code)
		}
	}
	if len(got.Refused) != 6 || got.Called != 201 {
		t.Fatalf("the function got %+v", got)
	}
	h.kv.mu.Lock()
	keys := append([]string(nil), h.kv.calls...)
	h.kv.mu.Unlock()
	h.codeq.mu.Lock()
	published := append([]string(nil), h.codeq.published...)
	h.codeq.mu.Unlock()
	if !reflect.DeepEqual(keys, []string{"get acme app:a"}) || len(published) != 1 || len(invoker.calls) != 1 || invoker.calls[0].Ref.Function != "charge" {
		t.Fatalf("the services were reached with keys %q, messages %q, calls %+v", keys, published, invoker.calls)
	}
}

// A kept process keeps the interpreter of its cs-python function too: the
// next invocation of the version finds its module loaded, with the globals
// the last one left. An invocation with other secrets, which the process
// still runs, gets an interpreter of its own, and so does the function of
// another tenant, in a process of its own.
func TestAKeptProcessKeepsItsPythonInterpreter(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep, c.IsolatePython = 1, 4, true })
	raw := pyBundle(t, 64, `
import cs
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    return {"statusCode": 200, "headers": {}, "body": "%d %s %s %s" % (runs, event["n"], cs.env.get("TOKEN"), ctx["tenant"])}
`)
	for i, tc := range []struct {
		function, tenant, token, want, start string
	}{
		{"acme/fn@1", "acme", "first", "1 0 first acme", StartSpare},
		{"acme/fn@1", "acme", "first", "2 1 first acme", StartKept},
		{"acme/fn@1", "acme", "first", "3 2 first acme", StartKept},
		{"acme/fn@1", "acme", "second", "1 3 second acme", StartKept},
		{"globex/fn@1", "globex", "second", "1 4 second globex", ""},
	} {
		job := named(tc.function, jobFor(tc.tenant, raw, 64, 20*time.Second))
		job.Request.Event = map[string]any{"n": i}
		job.Env = map[string]string{"TOKEN": tc.token}
		out := h.run(t.Context(), t, job)
		skipWithoutIsolation(t, out)
		if out.Status != "success" || out.Result == nil || out.Result.Body != tc.want {
			t.Fatalf("run %d = %s %+v %+v, want %q", i, out.Status, out.Error, out.Result, tc.want)
		}
		if how := h.starts()[i]; (tc.start != "" && how != tc.start) || (tc.start == "" && how == StartKept) {
			t.Fatalf("run %d started as %s", i, how)
		}
	}
}

// A pool holds the scratch directory of the cs-python interpreters of its
// processes to its quota: no file there grows beyond it, on every system, and
// where the interpreter runs in namespaces of its own the files together do
// not either, over the invocations of a kept process.
func TestAFunctionsProcessHoldsTheScratchOfItsInterpreterToTheQuota(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	raw := pyBundle(t, 64, `
import os, tempfile
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    path = os.path.join(tempfile.gettempdir(), "file-%d" % runs)
    try:
        with open(path, "wb") as f:
            for _ in range(event["megabytes"]):
                f.write(bytes(1 << 20))
        stopped = "nothing"
    except OSError as e:
        stopped = "errno %d" % e.errno
    return {"statusCode": 200, "headers": {}, "body": "%d %d %s" % (runs, os.path.getsize(path), stopped)}
`)
	write := func(t *testing.T, h *harness, megabytes int) string {
		t.Helper()
		job := named("acme/fn@1", jobFor("acme", raw, 64, 20*time.Second))
		job.Request.Event = map[string]any{"megabytes": megabytes}
		out := h.run(t.Context(), t, job)
		skipWithoutIsolation(t, out)
		if out.Status != "success" || out.Result == nil {
			t.Fatalf("outcome = %s %+v", out.Status, out.Error)
		}
		return out.Result.Body
	}
	t.Run("one file", func(t *testing.T) {
		h := newHarness(t, func(c *Config) { c.Spare, c.Keep, c.PythonScratchMB = 1, 4, 2 })
		// 3 MB to a file, with 2 MB of scratch and 64 MB of memory.
		if got, want := write(t, h, 3), fmt.Sprintf("1 %d errno %d", 2<<20, syscall.EFBIG); got != want {
			t.Fatalf("a function that writes a file of 3 MB with 2 MB of scratch answered %q, want %q", got, want)
		}
	})
	t.Run("the files of a kept interpreter", func(t *testing.T) {
		if goruntime.GOOS != "linux" {
			t.Skip("namespaces are Linux's")
		}
		h := newHarness(t, func(c *Config) { c.Spare, c.Keep, c.IsolatePython, c.PythonScratchMB = 1, 4, true, 2 })
		for run, want := range []string{
			fmt.Sprintf("1 %d nothing", 1<<20),
			fmt.Sprintf("2 %d nothing", 1<<20),
			fmt.Sprintf("3 0 errno %d", syscall.ENOSPC),
		} {
			if got := write(t, h, 1); got != want {
				t.Fatalf("run %d of a function that writes a megabyte to a new file, with 2 MB of scratch, answered %q, want %q", run+1, got, want)
			}
		}
	})
}

// The interpreter a kept process keeps is held to the deadline of each
// invocation: one that does not answer in time is ended, the process is not
// kept, and the next invocation runs in an interpreter of its own.
func TestAKeptPythonInterpreterIsHeldToEachDeadline(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep, c.IsolatePython = 1, 4, true })
	raw := pyBundle(t, 64, `
import time
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    print("run", runs)
    if event.get("sleep"):
        time.sleep(30)
    return {"statusCode": 200, "headers": {}, "body": str(runs)}
`)
	run := func(sleep bool) (status, body, logs string) {
		job := named("acme/fn@1", jobFor("acme", raw, 64, 2*time.Second))
		job.Request.Event = map[string]any{"sleep": sleep}
		out := h.run(t.Context(), t, job)
		skipWithoutIsolation(t, out)
		if out.Result != nil {
			body = out.Result.Body
		}
		return out.Status, body, strings.Join(out.Logs, ",")
	}
	if status, body, _ := run(false); status != "success" || body != "1" {
		t.Fatalf("the first run = %s %q", status, body)
	}
	if status, _, logs := run(true); status != "timeout" || logs != "[info] run 2" {
		t.Fatalf("the run past its deadline = %s, logs %q", status, logs)
	}
	if status, body, _ := run(false); status != "success" || body != "1" {
		t.Fatalf("the run after a timeout = %s %q", status, body)
	}
}
