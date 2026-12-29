package python

import (
	"context"
	"fmt"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// The interpreter is held to the function's memory by the operating system,
// where the system can do that, and a function that passes the limit fails by
// name. A function within it is not disturbed.
func TestAFunctionCannotTakeMoreMemoryThanItMay(t *testing.T) {
	skipIfNoPython3(t)
	if goruntime.GOOS != "linux" {
		t.Skip("only Linux lets a process limit its own memory")
	}
	manifest := defaultManifest() // 64 MB
	r := testRunner(0, 0, 0)

	hungry := `
import sys
def handler(event, ctx):
    sys.stderr.write("before\n")
    keep = []
    while True:
        keep.append(bytearray(1 << 20))
`
	out := r.Execute(context.Background(), buildPyBundle(t, manifest, hungry), defaultInvocation(10*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeMemoryLimit || out.ResolvedCode != cserrors.CSRuntimeMemory {
		t.Fatalf("a function that grows without end = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if out.Error.Message != rt.MemoryLimitMessage(64) || len(out.Logs) == 0 || out.Logs[0] != "[error] before" {
		t.Fatalf("message %q, logs %q", out.Error.Message, out.Logs)
	}

	// 40 MB of a limit of 64.
	modest := `
def handler(event, ctx):
    keep = bytearray(40 << 20)
    return {"statusCode": 200, "headers": {}, "body": str(len(keep))}
`
	if out := r.Execute(context.Background(), buildPyBundle(t, manifest, modest), defaultInvocation(10*time.Second)); out.Status != "success" || out.Result.Body != "41943040" {
		t.Fatalf("a function within its limit = %s %+v", out.Status, out.Error)
	}

	// The same 40 MB with the version limited to 16: the limit of the
	// version is the one that holds.
	ctx := rt.WithLimits(context.Background(), rt.Limits{MemoryMB: 16})
	out = r.Execute(ctx, buildPyBundle(t, manifest, modest), defaultInvocation(10*time.Second))
	if out.Status != "error" || out.Error.Type != rt.ErrorTypeMemoryLimit || out.Error.Message != rt.MemoryLimitMessage(16) {
		t.Fatalf("40 MB with a limit of 16 = %s %+v", out.Status, out.Error)
	}

	// A function that handles the failure goes on: the limit held.
	careful := `
def handler(event, ctx):
    try:
        keep = bytearray(1 << 30)
        body = "allocated"
    except MemoryError:
        body = "refused"
    return {"statusCode": 200, "headers": {}, "body": body}
`
	if out := r.Execute(context.Background(), buildPyBundle(t, manifest, careful), defaultInvocation(10*time.Second)); out.Status != "success" || out.Result.Body != "refused" {
		t.Fatalf("a function that handles MemoryError = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}

// The limits are on the process before any code of the function runs, and the
// function cannot lift them.
func TestTheLimitsOfTheInterpreterCannotBeLifted(t *testing.T) {
	skipIfNoPython3(t)
	r := testRunner(0, 0, 0)
	reads := `
import resource
def handler(event, ctx):
    cpu = resource.getrlimit(resource.RLIMIT_CPU)
    core = resource.getrlimit(resource.RLIMIT_CORE)
    return {"statusCode": 200, "headers": {}, "body": "%d %d %d %d" % (cpu[0], cpu[1], core[0], core[1])}
`
	// A deadline of 2.5 s rounds up to 3 s of processor time, and one more.
	out := r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), reads), defaultInvocation(2500*time.Millisecond))
	if out.Status != "success" || out.Result.Body != "4 4 0 0" {
		t.Fatalf("the limits the function sees = %s %+v %+v", out.Status, out.Error, out.Result)
	}

	lifts := `
import resource
resource.setrlimit(resource.RLIMIT_CPU, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
`
	out = r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), lifts), defaultInvocation(5*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "CapabilityDenied" || out.ResolvedCode != cserrors.CSRuntimeCapDenied {
		t.Fatalf("a function that lifts its limit = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if !strings.Contains(out.Error.Message, "resource.setrlimit") {
		t.Fatalf("message = %q", out.Error.Message)
	}
}

// busyThreads is how many threads a function of these tests keeps busy to use
// its processor time before its deadline. A machine shares its processors
// among the threads that want one, so the share of the function is that of
// its threads among them all: with one for each processor, a machine with ten
// times as many threads of other work gave the function less than a
// processor, and its deadline came first. The number does not follow the
// processors of the machine, so that what the threads hold does not either:
// on Linux their stacks count as memory of the function, and the functions
// ask for small ones (threading.stack_size).
const busyThreads = 64

// A function that keeps several threads busy uses its processor time before
// its deadline, and the system ends it.
func TestAFunctionIsEndedAtItsProcessorTime(t *testing.T) {
	skipIfNoPython3(t)
	r := testRunner(0, 0, 0)
	if goruntime.NumCPU() < 4 {
		t.Skipf("with %d processors the deadline comes first", goruntime.NumCPU())
	}
	// hashlib releases the interpreter's lock while it works, so each thread
	// uses a processor of its own.
	burns := fmt.Sprintf(`
import hashlib, threading
block = bytes(64 << 20)
def burn():
    while True:
        hashlib.sha256(block).digest()
threading.stack_size(1 << 18)
for _ in range(%d):
    threading.Thread(target=burn, daemon=True).start()
threading.Event().wait()
`, busyThreads)
	manifest := defaultManifest()
	manifest.Limits.MemoryMB = 512
	manifest.Limits.TimeoutMS = 30000
	started := time.Now()
	// 10 s of deadline allow 11 s of processor time, which four processors
	// give in about three seconds on a machine that does nothing else.
	out := r.Execute(context.Background(), buildPyBundle(t, manifest, burns), defaultInvocation(10*time.Second))
	elapsed := time.Since(started)
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeCPULimit {
		t.Fatalf("after %v: %s %+v", elapsed, out.Status, out.Error)
	}
	if elapsed > 9800*time.Millisecond || !strings.Contains(out.Error.Message, "11 seconds of processor time") {
		t.Fatalf("ended after %v with %q; the deadline was 10 s", elapsed, out.Error.Message)
	}
}

// A function cannot signal processes, map shared memory, or write a file
// larger than its memory.
func TestAFunctionCannotReachAroundItsLimits(t *testing.T) {
	skipIfNoPython3(t)
	r := testRunner(0, 0, 0)
	// The signals are 0, which only asks whether a process is there: should
	// the refusal ever go, the test fails without taking down whoever runs
	// it.
	for name, tc := range map[string]struct{ source, want string }{
		"signal the server": {`
import os
os.kill(os.getppid(), 0)
`, "os.kill"},
		"signal every process of the group": {`
import os
os.killpg(0, 0)
`, "os.killpg"},
		"map shared memory": {`
import mmap
m = mmap.mmap(-1, 1 << 30)
`, "mmap.__new__"},
	} {
		t.Run(name, func(t *testing.T) {
			out := r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), tc.source), defaultInvocation(10*time.Second))
			if out.Status != "error" || out.Error == nil || out.Error.Type != "CapabilityDenied" || !strings.Contains(out.Error.Message, tc.want) {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
		})
	}

	// A file at most as large as the function's memory, 64 MB here.
	writes := `
import os, tempfile
def handler(event, ctx):
    path = os.path.join(tempfile.gettempdir(), "big")
    try:
        with open(path, "wb") as f:
            for _ in range(80):
                f.write(bytes(1 << 20))
        body = "wrote %d" % os.path.getsize(path)
    except OSError as e:
        body = "stopped at %d: errno %d" % (os.path.getsize(path), e.errno)
    return {"statusCode": 200, "headers": {}, "body": body}
`
	out := r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), writes), defaultInvocation(10*time.Second))
	if out.Status != "success" || out.Result.Body != fmt.Sprintf("stopped at %d: errno 27", 64<<20) {
		t.Fatalf("a function that writes 80 MB = %s %+v %+v", out.Status, out.Error, out.Result)
	}
}

func TestTheEndOfAnInterpreterOutOfMemory(t *testing.T) {
	for text, want := range map[string]bool{
		"Traceback (most recent call last):\n  File \"<string>\", line 6\nMemoryError\n":  true,
		"Traceback (most recent call last):\nMemoryError: cannot allocate\n":              true,
		"object type name: MemoryError\nobject repr     : MemoryError()\nlost sys.stderr": true,
		"the function logged the word MemoryError\nValueError: bad input":                 false,
		"": false,
	} {
		if got := endedInMemoryError(text); got != want {
			t.Errorf("endedInMemoryError(%q) = %v, want %v", text, got, want)
		}
	}
}
