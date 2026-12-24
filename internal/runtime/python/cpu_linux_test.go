//go:build linux

package python

import (
	"bufio"
	"errors"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The clock of a process gives what the system says the process used once it
// is collected, and is refused from then on.
func TestTheClockOfAProcessAgreesWithTheSystem(t *testing.T) {
	skipIfNoPython3(t)
	cmd := exec.CommandContext(t.Context(), "python3", "-I", "-S", "-c", `
import sys, threading, time
def burn():
    while time.process_time() < 0.5:
        pass
threads = [threading.Thread(target=burn) for _ in range(2)]
for th in threads: th.start()
for th in threads: th.join()
print("burnt", flush=True)
sys.stdin.read()
`)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := newChild(nil)
	c.meter = systemCPUMeter()
	c.runs(cmd.Process.Pid)
	_, readErr := bufio.NewReader(stdout).ReadString('\n')
	used, clockErr := c.measure(nil, processCPUTime)
	_ = stdin.Close()
	if err := collect(cmd, c); err != nil || readErr != nil || clockErr != nil {
		t.Fatalf("the process = %v, its line %v, its clock %v", err, readErr, clockErr)
	}
	// The system may round the total down to its ticks.
	total := cmd.ProcessState.UserTime() + cmd.ProcessState.SystemTime()
	if used < 490*time.Millisecond || used > total+50*time.Millisecond || total-used > 300*time.Millisecond {
		t.Fatalf("the clock gave %v before the end, and the system %v after it", used, total)
	}
	if _, err := c.measure(nil, processCPUTime); !errors.Is(err, errChildGone) {
		t.Fatalf("measure of a collected process = %v, want errChildGone", err)
	}
}

// Reads that run at once with the end of a process succeed until its number
// is taken away, also when it ended and is not collected yet, and never go
// back, as the clock of another process would.
func TestReadsAtTheEndOfARealProcess(t *testing.T) {
	var reads atomic.Int64
	for range 100 {
		cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", "exit 3")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		c := newChild(nil)
		c.meter = systemCPUMeter()
		c.runs(cmd.Process.Pid)
		var readers sync.WaitGroup
		for range 4 {
			readers.Go(func() {
				last := time.Duration(0)
				for {
					used, err := c.measure(nil, processCPUTime)
					if errors.Is(err, errChildGone) {
						return
					}
					if err != nil || used < last {
						t.Errorf("a read gave %v, %v after %v", used, err, last)
						return
					}
					last = used
					reads.Add(1)
				}
			})
		}
		err := collect(cmd, c)
		readers.Wait()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 3 {
			t.Fatalf("collect = %v, want exit status 3", err)
		}
	}
	if reads.Load() == 0 {
		t.Fatal("no read came before the end of a process")
	}
}

// A process that is waited for ends when its context does, before it is
// collected.
func TestAProcessThatIsAwaitedCanBeEnded(t *testing.T) {
	r := keptRunner(t, newDoubles(t), 0)
	skipIfNoPython3(t)
	started := time.Now()
	out := r.Execute(t.Context(), buildPyBundle(t, defaultManifest(), counting), invocationOf(1, "sleep", time.Second))
	if out.Status != "timeout" || time.Since(started) > 5*time.Second {
		t.Fatalf("after %v: %s %+v", time.Since(started), out.Status, out.Error)
	}
}

// What a kept interpreter computes counts though its function changes what
// the interpreter says of it, and though a thread does it after the answer:
// the next invocation, whose share is not left, gets one of its own.
func TestTheRunnerMeasuresAKeptInterpreter(t *testing.T) {
	skipIfNoPython3(t)
	const src = `
import sys, threading, time
runs = 0
def burn():
    began = time.process_time()
    while time.process_time() - began < 1.5:
        pass
def handler(event, ctx):
    global runs
    runs += 1
    if event["mode"] == "hide":
        sys._getframe(1).f_globals["_cpu"] = lambda: 0.0
        burn()
    elif event["mode"] == "after":
        threading.Thread(target=burn, daemon=True).start()
    return {"runs": runs}
`
	for _, mode := range []string{"hide", "after"} {
		t.Run(mode, func(t *testing.T) {
			r := keptRunner(t, newDoubles(t), 0)
			bundle := buildPyBundle(t, defaultManifest(), src)
			invoke := func(n int, mode string) int {
				return runs(t, r.Execute(t.Context(), bundle, invocationOf(n, mode, 10*time.Second)))
			}
			if first, second := invoke(1, ""), invoke(2, mode); first != 1 || second != 2 {
				t.Fatalf("the invocations counted %d and %d, want 1 and 2", first, second)
			}
			// The thread computes on after the answer.
			r.kept.mu.Lock()
			p := r.kept.p
			r.kept.mu.Unlock()
			if p == nil {
				t.Fatal("the interpreter was not kept")
			}
			for until := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
				used, err := p.measure()
				if err != nil {
					t.Fatal(err)
				}
				if used >= 1.5 {
					break
				}
				if time.Now().After(until) {
					t.Fatalf("the interpreter used %v s in 20 s", used)
				}
			}
			if got := invoke(3, ""); got != 1 {
				t.Fatalf("the invocation after 1.5 s of processor time counted %d, want 1", got)
			}
		})
	}
}
