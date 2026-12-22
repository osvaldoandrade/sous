//go:build linux

package python

import (
	"os/exec"
	goruntime "runtime"
	"syscall"
)

// runTiedToParent runs the interpreter so that the system ends it when the
// process that started it ends, however that happens. Without that, an
// interpreter that left the process group of its parent would outlive a
// parent that was ended for its function's sake.
//
// The system ties a child to the thread that started it, not to the process,
// so that thread is held for as long as the child runs. started is called
// once it runs.
func runTiedToParent(cmd *exec.Cmd, started func()) error {
	goruntime.LockOSThread()
	defer goruntime.UnlockOSThread()
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
	if err := cmd.Start(); err != nil {
		return err
	}
	startedNow(started)
	return cmd.Wait()
}
