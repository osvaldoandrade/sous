package python

import (
	"cmp"
	"context"
	"fmt"
	"os/exec"
	goruntime "runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// keptRunner is a runner of the tests over d's services that keeps the
// interpreter of an invocation for the next one of the same version, as the
// runner of a function's process does: isolated where this system allows it.
// Zero caps are the defaults.
func keptRunner(t *testing.T, d *doubles, maxResultBytes int) *Runner {
	t.Helper()
	r := New(rt.Wiring{
		KV: d.kv, CodeQ: d.codeq, Cadence: d.cadence, Invoker: d.invoker, MaxResultBytes: maxResultBytes,
		AllowPrivateHosts: true, IsolatePython: isolation() == nil, KeepPython: true,
	})
	t.Cleanup(r.Close)
	return r
}

// counting is a function that counts its invocations in a global of its
// module, and answers the count with what its event asks of it.
const counting = `
import cs, os, sys, time
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    print("run", runs, "of", ctx["activation_id"])
    mode = event.get("mode")
    if mode == "sleep":
        time.sleep(30)
    elif mode == "exit":
        os._exit(3)
    elif mode == "raise":
        raise ValueError("bad input")
    elif mode == "choose":
        raise cs.CsError("CARD_DECLINED", "the card was declined", retryable=False)
    elif mode == "host":
        cs.kv.get("other:key")
    elif mode == "invalid":
        return {"statusCode": 700}
    elif mode == "large":
        return {"statusCode": 200, "headers": {}, "body": "x" * 4096}
    elif mode == "burn":
        began = time.process_time()
        while time.process_time() - began < event["seconds"]:
            pass
    return {"runs": runs, "event": event.get("n")}
`

// invocationOf is an invocation of the tests with the deadline, as activation
// act-<n>, whose event asks for mode.
func invocationOf(n int, mode string, deadline time.Duration) domain.InvocationRequest {
	req := defaultInvocation(deadline)
	req.ActivationID = fmt.Sprintf("act-%d", n)
	req.Event = map[string]any{"n": n, "mode": mode}
	return req
}

// runs is the count a successful invocation of counting answered.
func runs(t *testing.T, out rt.ExecutionOutput) int {
	t.Helper()
	var got struct {
		Runs int `json:"runs"`
	}
	body(t, out, &got)
	return got.Runs
}

// The runner looks for python3 when it has to start an interpreter, and not
// for an invocation that the interpreter it kept serves: that one runs
// already, and the search of the PATH would be a fifth of what such an
// invocation takes.
func TestAKeptInterpreterIsNotLookedForAgain(t *testing.T) {
	skipIfNoPython3(t)
	r := keptRunner(t, newDoubles(t), 0)
	searches := 0
	r.lookPath = func(name string) (string, error) {
		searches++
		return exec.LookPath(name)
	}
	bundle := buildPyBundle(t, defaultManifest(), counting)
	for n := 1; n <= 3; n++ {
		if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(n, "", 10*time.Second))); got != n {
			t.Fatalf("invocation %d counted %d: the interpreter was not kept", n, got)
		}
	}
	if searches != 1 {
		t.Fatalf("three invocations of one kept interpreter searched the PATH %d times, want once, to start it", searches)
	}
	// An interpreter that has to be started is looked for, and one that is
	// not found fails the invocation as before.
	r.lookPath = func(string) (string, error) { return "", exec.ErrNotFound }
	other := buildPyBundle(t, defaultManifest(), counting+"# another version\n")
	out := r.Execute(t.Context(), other, invocationOf(4, "", 10*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "RuntimeUnavailable" || !strings.Contains(out.Error.Message, "python3 not on PATH") {
		t.Fatalf("without python3 on the PATH: %s %+v", out.Status, out.Error)
	}
}

// A kept interpreter serves the next invocations of its version: the module
// loads once and keeps its globals, and each invocation has its own event, its
// own ctx and its own log.
func TestAKeptInterpreterServesTheNextInvocationsOfItsVersion(t *testing.T) {
	skipIfNoPython3(t)
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	for n := 1; n <= 3; n++ {
		out := r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second))
		var got struct {
			Runs  int `json:"runs"`
			Event int `json:"event"`
		}
		body(t, out, &got)
		if got.Runs != n || got.Event != n {
			t.Fatalf("invocation %d answered %+v: the interpreter was not kept", n, got)
		}
		if want := []string{fmt.Sprintf("[info] run %d of act-%d", n, n)}; !slices.Equal(out.Logs, want) {
			t.Fatalf("invocation %d logged %q, want %q", n, out.Logs, want)
		}
	}
}

// An interpreter is kept for one version of one function of one tenant, with
// the secrets and the memory it was started with, and serves nothing else: an
// invocation that differs in any of them gets an interpreter of its own.
func TestAKeptInterpreterServesItsVersionOnly(t *testing.T) {
	skipIfNoPython3(t)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	secrets := map[string]string{"TOKEN": "one"}
	for name, change := range map[string]func(ctx context.Context, bundle []byte, req *domain.InvocationRequest) (context.Context, []byte){
		"another tenant": func(ctx context.Context, b []byte, req *domain.InvocationRequest) (context.Context, []byte) {
			req.Tenant = "t_other"
			return ctx, b
		},
		"another namespace": func(ctx context.Context, b []byte, req *domain.InvocationRequest) (context.Context, []byte) {
			req.Namespace = "other"
			return ctx, b
		},
		"another function": func(ctx context.Context, b []byte, req *domain.InvocationRequest) (context.Context, []byte) {
			req.Ref.Function = "other"
			return ctx, b
		},
		"another version": func(ctx context.Context, b []byte, req *domain.InvocationRequest) (context.Context, []byte) {
			req.Ref.Version = 2
			return ctx, b
		},
		"another bundle": func(ctx context.Context, _ []byte, _ *domain.InvocationRequest) (context.Context, []byte) {
			return ctx, buildPyBundle(t, defaultManifest(), counting+"\n# another bundle\n")
		},
		"other secrets": func(ctx context.Context, b []byte, _ *domain.InvocationRequest) (context.Context, []byte) {
			return rt.WithEnv(ctx, map[string]string{"TOKEN": "two"}), b
		},
		"no secrets": func(ctx context.Context, b []byte, _ *domain.InvocationRequest) (context.Context, []byte) {
			return rt.WithEnv(ctx, nil), b
		},
		"another memory limit": func(ctx context.Context, b []byte, _ *domain.InvocationRequest) (context.Context, []byte) {
			return rt.WithLimits(ctx, rt.Limits{MemoryMB: 128}), b
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := keptRunner(t, newDoubles(t), 0)
			ctx := rt.WithEnv(t.Context(), secrets)
			for n := 1; n <= 2; n++ {
				// The same secrets in another map are the same secrets.
				ctx := rt.WithEnv(ctx, map[string]string{"TOKEN": "one"})
				if got := runs(t, r.Execute(ctx, bundle, invocationOf(n, "", 5*time.Second))); got != n {
					t.Fatalf("invocation %d of the same version counted %d", n, got)
				}
			}
			req := invocationOf(3, "", 5*time.Second)
			other, otherBundle := change(ctx, bundle, &req)
			if got := runs(t, r.Execute(other, otherBundle, req)); got != 1 {
				t.Fatalf("with %s the interpreter of the version counted %d", name, got)
			}
		})
	}
}

// What an invocation changes of the process of a kept interpreter (its
// environment, its working directory, its standard streams) is put back for
// the next one, as function.py left it; a line left without its end is the
// log of the invocation that wrote it.
func TestEachInvocationOfAKeptInterpreterFindsTheProcessAsTheModuleLeftIt(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import io, os, sys
os.environ["AT_LOAD"] = "kept"
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    seen = {"runs": runs, "leak": os.environ.get("LEAK"), "at_load": os.environ.get("AT_LOAD"), "cwd": os.getcwd()}
    print("run", runs)
    sys.stdout.write("no end of line")
    os.environ["LEAK"] = "from run %d" % runs
    os.chdir("/")
    sys.stdout = io.StringIO()
    sys.stderr = io.StringIO()
    return seen
`
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), src)
	var first map[string]any
	for n := 1; n <= 2; n++ {
		out := r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second))
		var got map[string]any
		body(t, out, &got)
		if n == 1 {
			first = got
		}
		if got["runs"] != float64(n) || got["leak"] != nil || got["at_load"] != "kept" || got["cwd"] != first["cwd"] || got["cwd"] == "/" {
			t.Fatalf("invocation %d found %v", n, got)
		}
		if want := []string{fmt.Sprintf("[info] run %d", n), "[info] no end of line"}; !slices.Equal(out.Logs, want) {
			t.Fatalf("invocation %d logged %q, want %q", n, out.Logs, want)
		}
	}
}

// The secrets of a kept interpreter are those of the invocation it serves:
// cs.env reads them from its host, and an invocation with other secrets gets
// an interpreter of its own, where nothing the module kept of the first ones
// is left.
func TestAKeptInterpreterSeesTheSecretsOfTheInvocationOnly(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs
seen = []
def handler(event, ctx):
    seen.append(cs.env.get("TOKEN"))
    return {"seen": seen, "names": cs.env.list()}
`
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), src)
	for i, tc := range []struct {
		env  map[string]string
		seen []any
	}{
		{map[string]string{"TOKEN": "first"}, []any{"first"}},
		{map[string]string{"TOKEN": "first"}, []any{"first", "first"}},
		{map[string]string{"TOKEN": "second"}, []any{"second"}},
		{nil, []any{nil}},
	} {
		out := r.Execute(rt.WithEnv(t.Context(), tc.env), bundle, invocationOf(i, "", 5*time.Second))
		var got struct {
			Seen  []any    `json:"seen"`
			Names []string `json:"names"`
		}
		body(t, out, &got)
		if !slices.Equal(got.Seen, tc.seen) || len(got.Names) != len(tc.env) {
			t.Fatalf("invocation %d with %v saw %+v, want %v", i, tc.env, got, tc.seen)
		}
	}
}

// An invocation that ends its kept interpreter, or after which the
// interpreter may be broken, leaves the next one an interpreter of its own;
// one that answered, or failed on purpose, leaves the interpreter to the next.
func TestAKeptInterpreterIsReplacedWhenItMayBeBroken(t *testing.T) {
	skipIfNoPython3(t)
	for _, tc := range []struct {
		mode    string
		status  string
		errType string
		kept    bool
	}{
		{"", "success", "", true},
		{"choose", "error", rt.ErrorTypeException, true},
		{"invalid", "error", rt.ErrorTypeInvalidResponse, true},
		{"raise", "error", rt.ErrorTypeException, false},
		{"host", "error", rt.ErrorTypeException, false},
		{"exit", "error", rt.ErrorTypeException, false},
		{"sleep", "timeout", rt.ErrorTypeTimeout, false},
	} {
		t.Run(cmp.Or(tc.mode, "answer"), func(t *testing.T) {
			r := keptRunner(t, newDoubles(t), 0)
			bundle := buildPyBundle(t, defaultManifest(), counting)
			// The same deadline, so that the second invocation finds the
			// interpreter of the first fit for it.
			if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(1, "", 2*time.Second))); got != 1 {
				t.Fatalf("the first invocation counted %d", got)
			}
			out := r.Execute(t.Context(), bundle, invocationOf(2, tc.mode, 2*time.Second))
			if out.Status != tc.status || (tc.errType != "" && (out.Error == nil || out.Error.Type != tc.errType)) {
				t.Fatalf("mode %q = %s %+v", tc.mode, out.Status, out.Error)
			}
			if !slices.Contains(out.Logs, "[info] run 2 of act-2") {
				t.Fatalf("mode %q was not served by the kept interpreter: logs %q", tc.mode, out.Logs)
			}
			want := 1
			if tc.kept {
				want = 3
			}
			if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(3, "", 2*time.Second))); got != want {
				t.Fatalf("after mode %q the next invocation counted %d, want %d", tc.mode, got, want)
			}
		})
	}
}

// A kept interpreter is replaced before its processor time runs short of the
// next invocation's: an invocation that used much of it leaves the next one an
// interpreter of its own, and one that used little leaves its own.
func TestAKeptInterpreterIsReplacedBeforeItsProcessorTimeRunsShort(t *testing.T) {
	skipIfNoPython3(t)
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	// A deadline of 10 s allows 11 s of processor time, and the interpreter
	// keeps a second more than that, so that after 1.5 s of an invocation
	// the next one does not fit. The deadline is long enough for a loaded
	// machine to give the burn its 1.5 s before it comes.
	invoke := func(n int, burn float64) int {
		req := invocationOf(n, "", 10*time.Second)
		if burn > 0 {
			req.Event = map[string]any{"n": n, "mode": "burn", "seconds": burn}
		}
		return runs(t, r.Execute(t.Context(), bundle, req))
	}
	if got := []int{invoke(1, 0), invoke(2, 1.5), invoke(3, 0), invoke(4, 0)}; !slices.Equal(got, []int{1, 2, 1, 2}) {
		t.Fatalf("the invocations counted %v: after 1.5 s of the 11 s an invocation may use, the next one needs an interpreter of its own", got)
	}
}

// Each invocation of a kept interpreter is held to its own processor time: the
// system ends the interpreter of a function that keeps several threads busy,
// and one that answers after it used more than its share fails all the same.
func TestEachInvocationOfAKeptInterpreterIsHeldToItsProcessorTime(t *testing.T) {
	skipIfNoPython3(t)
	if goruntime.NumCPU() < 4 {
		t.Skipf("with %d processors the deadline comes first", goruntime.NumCPU())
	}
	src := `
import hashlib, threading, time
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    if event.get("threads"):
        block = bytes(1 << 20)
        began = time.process_time()
        def burn():
            while time.process_time() - began < event.get("until", 1e9):
                hashlib.sha256(block).digest()
        threads = [threading.Thread(target=burn, daemon=True) for _ in range(event["threads"])]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
    return {"runs": runs}
`
	manifest := defaultManifest()
	manifest.Limits.MemoryMB = 512
	manifest.Limits.TimeoutMS = 30000
	bundle := buildPyBundle(t, manifest, src)
	// As many threads as the machine has processors: a machine busy with
	// other work gives the function its share by its threads.
	threads := goruntime.NumCPU()
	for name, event := range map[string]map[string]any{
		// Ended by the system.
		"a function that does not stop": {"threads": threads},
		// 11.4 s of the 11 s a deadline of 10 s allows, then an answer.
		"a function that stops past its share": {"threads": threads, "until": 11.4},
	} {
		t.Run(name, func(t *testing.T) {
			r := keptRunner(t, newDoubles(t), 0)
			// A deadline of 10 s allows 11 s of processor time, which four
			// threads use in about three on a machine that does nothing
			// else. A shorter deadline leaves a loaded machine no room: 4 s
			// of processor time within 3 s are more than it gives.
			if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(1, "", 10*time.Second))); got != 1 {
				t.Fatalf("the first invocation counted %d", got)
			}
			req := invocationOf(2, "", 10*time.Second)
			req.Event = event
			started := time.Now()
			out := r.Execute(t.Context(), bundle, req)
			elapsed := time.Since(started)
			if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeCPULimit || !strings.Contains(out.Error.Message, "11 seconds of processor time") {
				t.Fatalf("after %v: %s %+v", elapsed, out.Status, out.Error)
			}
			if elapsed > 9800*time.Millisecond {
				t.Fatalf("ended after %v; the deadline was 10 s", elapsed)
			}
			if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(3, "", 10*time.Second))); got != 1 {
				t.Fatalf("after an invocation past its processor time the next one counted %d", got)
			}
		})
	}
}

// Each invocation of a kept interpreter is held to the memory of the function:
// one that passes it fails by name, and the next one gets an interpreter of
// its own.
func TestEachInvocationOfAKeptInterpreterIsHeldToItsMemory(t *testing.T) {
	skipIfNoPython3(t)
	if goruntime.GOOS != "linux" {
		t.Skip("only Linux lets a process limit its own memory")
	}
	src := `
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    if event.get("mode") == "grow":
        keep = []
        while True:
            keep.append(bytearray(1 << 20))
    return {"runs": runs}
`
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), src) // 64 MB
	if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(1, "", 10*time.Second))); got != 1 {
		t.Fatalf("the first invocation counted %d", got)
	}
	out := r.Execute(t.Context(), bundle, invocationOf(2, "grow", 10*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeMemoryLimit || out.ResolvedCode != cserrors.CSRuntimeMemory {
		t.Fatalf("a kept function that grows without end = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(3, "", 10*time.Second))); got != 1 {
		t.Fatalf("after the memory limit the next invocation counted %d", got)
	}
}

// The result of each invocation of a kept interpreter is cut to its cap on its
// own: a large one does not spill into the next.
func TestTheResultOfEachInvocationOfAKeptInterpreterIsCutOnItsOwn(t *testing.T) {
	skipIfNoPython3(t)
	r := keptRunner(t, newDoubles(t), 1024)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	out := r.Execute(t.Context(), bundle, invocationOf(1, "large", 5*time.Second))
	if out.Status != "success" || !out.Truncated || out.Result == nil || len(out.Result.Body) >= 4096 {
		t.Fatalf("a large answer = %s truncated=%v %+v", out.Status, out.Truncated, out.Error)
	}
	out = r.Execute(t.Context(), bundle, invocationOf(2, "", 5*time.Second))
	if got := runs(t, out); got != 2 || out.Truncated {
		t.Fatalf("the next invocation counted %d, truncated=%v", got, out.Truncated)
	}
}

// A runner that keeps interpreters still runs one invocation after another
// that runs at the same time: each has an interpreter, and one is kept.
func TestAKeptInterpreterServesOneInvocationAtATime(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import time
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    time.sleep(event.get("sleep", 0))
    return {"runs": runs}
`
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), src)
	done := make(chan rt.ExecutionOutput, 2)
	for range 2 {
		go func() {
			req := defaultInvocation(5 * time.Second)
			req.Event = map[string]any{"sleep": 0.5}
			done <- r.Execute(context.Background(), bundle, req)
		}()
	}
	for range 2 {
		if got := runs(t, <-done); got != 1 {
			t.Fatalf("an invocation at the same time as another counted %d", got)
		}
	}
	if got := runs(t, r.Execute(t.Context(), bundle, defaultInvocation(5*time.Second))); got != 2 {
		t.Fatalf("the invocation after them counted %d", got)
	}
}

// A closed runner keeps no interpreter: the next invocation starts its own.
func TestAClosedRunnerKeepsNoInterpreter(t *testing.T) {
	skipIfNoPython3(t)
	r := keptRunner(t, newDoubles(t), 0)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	for n := 1; n <= 2; n++ {
		if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second))); got != 1 {
			t.Fatalf("invocation %d counted %d", n, got)
		}
		r.Close()
	}
}

// keptOutcomes runs the invocation twice with a runner that keeps its
// interpreter, the second time in the interpreter of the first when it is fit
// for it, and returns both outcomes.
func keptOutcomes(t *testing.T, ctx context.Context, r *Runner, bundle []byte, deadline time.Duration) []rt.ExecutionOutput {
	t.Helper()
	return []rt.ExecutionOutput{
		r.Execute(ctx, bundle, defaultInvocation(deadline)),
		r.Execute(ctx, bundle, defaultInvocation(deadline)),
	}
}
