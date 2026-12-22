//go:build !linux

package python

import "os/exec"

// runTiedToParent runs the interpreter, and calls started once it runs. Only
// Linux can end a child with the process that started it; elsewhere an
// interpreter that left the process group of its parent lives on until its
// limit of processor time.
func runTiedToParent(cmd *exec.Cmd, started func()) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	startedNow(started)
	return cmd.Wait()
}
