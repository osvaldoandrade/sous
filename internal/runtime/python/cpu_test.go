//go:build linux || darwin

package python

import (
	"errors"
	"io"
	"os/exec"
	"sync"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// handClock is a clock of processor time the test sets: it gives used, and
// then adds step to it, or fails with err.
type handClock struct {
	mu         sync.Mutex
	used, step time.Duration
	err        error
}

func (c *handClock) read(int) (time.Duration, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	used := c.used
	c.used += c.step
	return used, c.err
}

func (c *handClock) set(used, step time.Duration, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.used, c.step, c.err = used, step, err
}

// clockedRunner is a runner that keeps interpreters and measures them with a
// clock of the test.
func clockedRunner(t *testing.T) (*Runner, *handClock) {
	t.Helper()
	clock := &handClock{}
	r := keptRunner(t, newDoubles(t), 0)
	r.meter = &cpuMeter{clock: clock.read, awaitEnd: awaitEnd}
	return r, clock
}

// incomplete are the meters that lack a part. The part each has fails the
// test when it is used.
func incomplete(t *testing.T) map[string]*cpuMeter {
	return map[string]*cpuMeter{
		"without a clock": {awaitEnd: func(int) error {
			t.Error("the end was awaited for a meter without a clock")
			return nil
		}},
		"without a way to await the end": {clock: func(int) (time.Duration, error) {
			t.Error("the clock was read though nothing held the process number")
			return 0, nil
		}},
		"without either": {},
	}
}

// exits3 runs a process that ends with status 3 as c, collects it, and fails
// the test when collecting it does not say so.
func exits3(t *testing.T, c *child) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", "exit 3")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c.runs(cmd.Process.Pid)
	err := collect(cmd, c)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 3 {
		t.Fatalf("collect = %v, want exit status 3", err)
	}
}

// A process nobody follows is collected all the same, and is not measured.
func TestAProcessWithoutAChildIsCollected(t *testing.T) {
	exits3(t, nil)
	if _, err := (*child)(nil).measure(nil, (&handClock{}).read); !errors.Is(err, errNoMeter) {
		t.Fatalf("measure of no child = %v, want errNoMeter", err)
	}
}

// With a meter that lacks a part, or none, a process is collected without the
// use of either part, and its number is taken away.
func TestAProcessWithoutAWholeMeterIsCollected(t *testing.T) {
	meters := incomplete(t)
	meters["none"] = nil
	for name, meter := range meters {
		t.Run(name, func(t *testing.T) {
			c := newChild(nil)
			c.meter = meter
			exits3(t, c)
			if c.pid != 0 {
				t.Fatalf("the child kept the number %d of a collected process", c.pid)
			}
		})
	}
}

// A process that ended can be measured until it is collected, and not after.
func TestAProcessIsMeasuredUntilItIsCollected(t *testing.T) {
	c := newChild(nil)
	clock := (&handClock{used: ours}).read
	c.meter = &cpuMeter{clock: clock, awaitEnd: func(pid int) error {
		err := awaitEnd(pid)
		if used, readErr := c.measure(nil, clock); err != nil || used != ours || readErr != nil {
			t.Errorf("after awaitEnd = %v, measure = %v, %v", err, used, readErr)
		}
		return err
	}}
	exits3(t, c)
	if _, err := c.measure(nil, clock); !errors.Is(err, errChildGone) {
		t.Fatalf("measure of a collected process = %v, want errChildGone", err)
	}
}

// A runner whose meter lacks a part keeps no interpreter: it neither uses the
// part it has nor goes by what the interpreter says. The answers stand.
func TestAnIncompleteMeterKeepsNoInterpreter(t *testing.T) {
	skipIfNoPython3(t)
	for name, meter := range incomplete(t) {
		t.Run(name, func(t *testing.T) {
			r := keptRunner(t, newDoubles(t), 0)
			r.meter = meter
			bundle := buildPyBundle(t, defaultManifest(), counting)
			for n := 1; n <= 2; n++ {
				if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second))); got != 1 {
					t.Fatalf("invocation %d counted %d: the interpreter was kept", n, got)
				}
			}
		})
	}
}

// With a clock, a session goes by it alone: what the interpreter says of its
// processor time does not count, also when the clock fails. Without one it
// goes by what the interpreter says.
func TestTheProcessorTimeOfARequest(t *testing.T) {
	failed := errors.New("no clock")
	type reading struct {
		used float64
		err  error
	}
	for name, tc := range map[string]struct {
		clock []reading // as the request goes out, and as it is answered
		want  cpuUse
	}{
		"without a clock":               {nil, cpuUse{used: 0.5, spent: 0.25, known: true}},
		"with a clock":                  {[]reading{{2, nil}, {5, nil}}, cpuUse{used: 5, spent: 3, known: true}},
		"a clock that fails at first":   {[]reading{{0, failed}, {5, nil}}, cpuUse{}},
		"a clock that fails at the end": {[]reading{{2, nil}, {0, failed}}, cpuUse{}},
		"a clock that goes back":        {[]reading{{2, nil}, {1, nil}}, cpuUse{}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDoubles(t).host(defaultInvocation(time.Minute), nil)
			in := frames(t, `{"type":"ready"}`, `{"type":"result","id":1,"value":1,"used":0.5,"spent":0.25}`)
			s, err := newSession(t.Context(), h, in, &recorder{}, []byte(`{}`), 1, true)
			if err != nil {
				t.Fatal(err)
			}
			if tc.clock != nil {
				s.measure = func() (float64, error) {
					if len(tc.clock) == 0 {
						return 0, io.EOF
					}
					next := tc.clock[0]
					tc.clock = tc.clock[1:]
					return next.used, next.err
				}
			}
			if err := s.serve(); err != nil || !s.answered() {
				t.Fatalf("serve = %v, answered %v", err, s.answered())
			}
			if s.cpu != tc.want {
				t.Fatalf("the request used %+v, want %+v", s.cpu, tc.want)
			}
		})
	}
}

// The processor time a kept interpreter uses after its answer counts before
// it serves the next invocation, which gets an interpreter of its own when
// what is left is less than its share.
func TestTheProcessorTimeUsedBetweenInvocationsCounts(t *testing.T) {
	skipIfNoPython3(t)
	r, clock := clockedRunner(t)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	invoke := func(n int) int {
		return runs(t, r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second)))
	}
	if first, second := invoke(1), invoke(2); first != 1 || second != 2 {
		t.Fatalf("the invocations counted %d and %d: the interpreter was not kept", first, second)
	}
	// It is kept with a second more than the share of an invocation.
	clock.set(1500*time.Millisecond, 0, nil)
	if got := invoke(3); got != 1 {
		t.Fatalf("after 1.5 s between two invocations the next one counted %d, want 1", got)
	}
}

// An interpreter whose processor time cannot be read is not kept. Its answer
// stands: the limit of the system held it.
func TestAnInterpreterThatCannotBeMeasuredIsNotKept(t *testing.T) {
	skipIfNoPython3(t)
	r, clock := clockedRunner(t)
	bundle := buildPyBundle(t, defaultManifest(), counting)
	invoke := func(n int) int {
		return runs(t, r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second)))
	}
	clock.set(0, 0, errors.New("no clock"))
	if first, second := invoke(1), invoke(2); first != 1 || second != 1 {
		t.Fatalf("without a reading the invocations counted %d and %d, want 1 and 1", first, second)
	}
	// Read again, it is kept; and ended when it cannot be read as the next
	// invocation comes.
	clock.set(0, 0, nil)
	if first, second := invoke(3), invoke(4); first != 1 || second != 2 {
		t.Fatalf("with readings the invocations counted %d and %d, want 1 and 2", first, second)
	}
	clock.set(0, 0, errors.New("no clock"))
	if got := invoke(5); got != 1 {
		t.Fatalf("an interpreter that could not be read any more counted %d, want 1", got)
	}
}

// What a function makes its interpreter say of its processor time changes
// nothing where the runner measures it: neither does it fail the invocation
// or end the interpreter, nor does it hide what the clock says.
func TestWhatTheInterpreterSaysOfItsProcessorTimeDoesNotCount(t *testing.T) {
	skipIfNoPython3(t)
	r, clock := clockedRunner(t)
	bundle := buildPyBundle(t, defaultManifest(), `
import sys
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    says = event["n"]
    sys._getframe(1).f_globals["_cpu"] = lambda: says
    return {"runs": runs}
`)
	invoke := func(says float64) rt.ExecutionOutput {
		req := defaultInvocation(5 * time.Second)
		req.Event = map[string]any{"n": says}
		return r.Execute(t.Context(), bundle, req)
	}
	if first, second := runs(t, invoke(1e6)), runs(t, invoke(1e6)); first != 1 || second != 2 {
		t.Fatalf("an interpreter that says it used 1e6 s counted %d and %d, want 1 and 2", first, second)
	}
	// 100 s between the readings, of the 6 s a deadline of 5 s allows.
	clock.set(0, 100*time.Second, nil)
	out := invoke(0)
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeCPULimit {
		t.Fatalf("an interpreter that says it used nothing = %s %+v, want CPULimitExceeded", out.Status, out.Error)
	}
}

// Where the runner has no meter, as on macOS, an interpreter is kept all the
// same, by what it says of its processor time.
func TestAnInterpreterIsKeptWhereThereIsNoMeter(t *testing.T) {
	skipIfNoPython3(t)
	r := keptRunner(t, newDoubles(t), 0)
	r.meter = nil
	bundle := buildPyBundle(t, defaultManifest(), counting)
	for n := 1; n <= 3; n++ {
		if got := runs(t, r.Execute(t.Context(), bundle, invocationOf(n, "", 5*time.Second))); got != n {
			t.Fatalf("invocation %d counted %d: the interpreter was not kept", n, got)
		}
	}
}
