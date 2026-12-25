//go:build unix

package python

import (
	"os/exec"
	"syscall"
	"testing"
)

// killed tells a process the system ended with SIGKILL from one that ended
// by itself or by another signal.
func TestKilledIsAProcessThatSIGKILLEnded(t *testing.T) {
	for name, c := range map[string]struct {
		signal syscall.Signal
		want   bool
	}{
		"ended by SIGKILL": {syscall.SIGKILL, true},
		"ended by SIGTERM": {syscall.SIGTERM, false},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command("sleep", "30")
			if err := cmd.Start(); err != nil {
				t.Skipf("no sleep to start: %v", err)
			}
			if err := cmd.Process.Signal(c.signal); err != nil {
				t.Fatal(err)
			}
			_ = cmd.Wait()
			if got := killed(cmd.ProcessState); got != c.want {
				t.Fatalf("killed = %v for a process that %s, want %v", got, cmd.ProcessState, c.want)
			}
		})
	}
	t.Run("ended by itself", func(t *testing.T) {
		cmd := exec.Command("false")
		_ = cmd.Run()
		if cmd.ProcessState == nil {
			t.Skip("no false to run")
		}
		if killed(cmd.ProcessState) {
			t.Fatalf("killed = true for a process that %s", cmd.ProcessState)
		}
	})
	if killed(nil) {
		t.Fatal("killed = true for a process that never ran")
	}
}
