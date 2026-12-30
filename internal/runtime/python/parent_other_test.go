//go:build unix && !linux

package python

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// saysItsNumber is the Python of a function that writes the number of its
// process to path, whole or not at all.
func saysItsNumber(path string) string {
	return fmt.Sprintf(`
    with open(%[1]q, "w") as f:
        f.write(str(os.getpid()))
    os.rename(%[1]q, %[2]q)
`, path+".tmp", path)
}

// An interpreter ends with the process that started it on a system that does
// not end it for the runner: when its function is busy and never comes back
// to the runtime, when it left the group of the process, which the invoker
// kills with the process of a function, when it closed the descriptors it
// found open, and when it is kept between the invocations of its function.
func TestAnInterpreterEndsWithTheProcessThatStartedIt(t *testing.T) {
	skipIfNoPython3(t)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		// how is what the process that starts the interpreter is started
		// with (envStartsAnInterpreter), and function what its handler does
		// once it said its number.
		how, function string
		// group has the process lead a group of its own, which is killed
		// with it, as the invoker kills the process of a function.
		group bool
	}{
		{name: "busy, out of the group that is killed with the process", how: "function", function: "    os.setsid()\n%s    while True:\n        pass\n", group: true},
		{name: "busy, when the process is killed alone", how: "function", function: "%s    while True:\n        pass\n"},
		{name: "busy, with the descriptors it found open closed", how: "function", function: "%s    os.closerange(5, 4096)\n    while True:\n        pass\n"},
		{name: "kept between invocations", how: "kept function", function: "%s    return {}\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			said := filepath.Join(t.TempDir(), "pid")
			starter := exec.Command(self, "-test.run=^$")
			starter.Env = append(os.Environ(), envStartsAnInterpreter+"="+c.how,
				envFunction+"=import os\ndef handler(event, ctx):\n"+fmt.Sprintf(c.function, saysItsNumber(said)))
			if c.group {
				starter.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			}
			ended, err := starter.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := starter.Start(); err != nil {
				t.Fatal(err)
			}
			kill := func() {
				if c.group {
					_ = syscall.Kill(-starter.Process.Pid, syscall.SIGKILL)
				}
				_ = starter.Process.Kill()
				_ = starter.Wait()
			}
			var interpreter int
			for until := time.Now().Add(10 * time.Second); interpreter == 0 && time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
				if raw, err := os.ReadFile(said); err == nil {
					interpreter, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
				}
			}
			if interpreter == 0 {
				kill()
				t.Fatal("the process did not start its interpreter in 10 s")
			}
			// Whatever happens next, the test leaves no interpreter behind.
			gone := false
			t.Cleanup(func() {
				if !gone {
					_ = syscall.Kill(interpreter, syscall.SIGKILL)
				}
			})
			if c.how == "kept function" {
				// The interpreter answered, and waits for its next request.
				status, _ := bufio.NewReader(ended).ReadString('\n')
				if strings.TrimSpace(status) != "success" {
					kill()
					t.Fatalf("the first invocation = %q", status)
				}
			}
			kill()
			began := time.Now()
			for until := began.Add(5 * time.Second); time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
				if errors.Is(syscall.Kill(interpreter, 0), syscall.ESRCH) {
					gone = true
					t.Logf("the interpreter %d was gone %v after the process that started it", interpreter, time.Since(began).Round(time.Millisecond))
					return
				}
			}
			t.Fatalf("the interpreter %d outlived the process that started it by 5 s", interpreter)
		})
	}
}

// An interpreter whose parent is not the process that started it lost that
// process before it could watch for its end: it ends at once, before anything
// else runs. One whose parent is that process goes on, and ends as it would
// without the watch, also when it ends right away.
func TestAnInterpreterThatStartsWithoutItsParentEndsAtOnce(t *testing.T) {
	skipIfNoPython3(t)
	// A process that ended and was collected: its number is nobody's.
	ended := exec.Command("python3", "-I", "-S", "-c", "pass")
	if err := ended.Run(); err != nil {
		t.Fatal(err)
	}
	run := func(parent int) (string, int) {
		t.Helper()
		var said bytes.Buffer
		cmd := exec.Command("python3", "-I", "-S", "-c", parentWatchSource(parent)+"print('ran')\n")
		cmd.Stdout, cmd.Stderr = &said, &said
		err := cmd.Run()
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		return said.String(), cmd.ProcessState.ExitCode()
	}
	for name, parent := range map[string]int{"a process that ended": ended.Process.Pid, "another process": os.Getppid()} {
		if said, code := run(parent); code != exitParentGone || said != "" {
			t.Errorf("started by this process and told that %s, %d, started it, the interpreter said %q and ended with %d, want nothing and %d", name, parent, said, code, exitParentGone)
		}
	}
	for range 10 {
		if said, code := run(os.Getpid()); code != 0 || said != "ran\n" {
			t.Fatalf("started by this process, the interpreter said %q and ended with %d, want it to run", said, code)
		}
	}
}

// A runner that reads how an interpreter ended is not gone. An interpreter
// that ended as it does when the process that started it is gone failed for
// no reason of its function: the outcome says so, by its type and in plain
// words, whatever the function wrote before. A function that ends that way
// itself is taken at its word.
func TestAnInterpreterThatTookItsParentForGoneIsNoFailureOfItsFunction(t *testing.T) {
	skipIfNoPython3(t)
	src := fmt.Sprintf(`
import os
def handler(event, ctx):
    os.write(2, b"what the function wrote before\n")
    os._exit(%d)
`, exitParentGone)
	bundle := buildPyBundle(t, defaultManifest(), src)
	outs := append([]rt.ExecutionOutput{testRunner(0, 0, 0).Execute(t.Context(), bundle, defaultInvocation(5*time.Second))},
		keptOutcomes(t, t.Context(), keptRunner(t, newDoubles(t), 0), bundle, 5*time.Second)...)
	for _, out := range outs {
		if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeCrashed || out.ResolvedCode != cserrors.CSRuntimeException ||
			out.Error.Message != "the interpreter ended itself as though the process that started it were gone" {
			t.Fatalf("outcome = %s %+v (%s), want error %s (%s)", out.Status, out.Error, out.ResolvedCode, rt.ErrorTypeCrashed, cserrors.CSRuntimeException)
		}
	}
}

// The thread that watches for the end of the process that started the
// interpreter is none of the function's: a function that counts its threads,
// or waits for them all, finds its own, and a signal the function waits for
// interrupts the function, not that thread.
func TestTheWatchOfTheParentIsNoThreadOfTheFunction(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import signal, threading, time
def rang(signum, frame):
    raise TimeoutError
def handler(event, ctx):
    for thread in threading.enumerate():
        if thread is not threading.current_thread():
            thread.join()
    signal.signal(signal.SIGALRM, rang)
    signal.setitimer(signal.ITIMER_REAL, 0.05)
    began = time.monotonic()
    try:
        time.sleep(4)
    except TimeoutError:
        pass
    return {"threads": [thread.name for thread in threading.enumerate()], "interrupted": time.monotonic() - began < 2}
`
	bundle := buildPyBundle(t, defaultManifest(), src)
	outs := append([]rt.ExecutionOutput{testRunner(0, 0, 0).Execute(t.Context(), bundle, defaultInvocation(10*time.Second))},
		keptOutcomes(t, t.Context(), keptRunner(t, newDoubles(t), 0), bundle, 10*time.Second)...)
	for _, out := range outs {
		var found struct {
			Threads     []string `json:"threads"`
			Interrupted bool     `json:"interrupted"`
		}
		body(t, out, &found)
		if !slices.Equal(found.Threads, []string{"MainThread"}) || !found.Interrupted {
			t.Fatalf("the function finds the threads %v, and its signal interrupted it: %v; want its own thread, interrupted", found.Threads, found.Interrupted)
		}
	}
}
