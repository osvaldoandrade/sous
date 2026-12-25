//go:build unix

package python

import (
	"os"
	"syscall"
)

// killed reports whether the system ended the process of state with SIGKILL,
// which is how it ends a process at its limit of processor time. It is false
// for a process that never ran.
func killed(state *os.ProcessState) bool {
	if state == nil {
		return false
	}
	status, ok := state.Sys().(syscall.WaitStatus)
	return ok && status.Signaled() && status.Signal() == syscall.SIGKILL
}
