//go:build !linux

package python

import "os/exec"

// runTiedToParent runs the interpreter, and tells c once it runs. Only Linux
// can end a child with the process that started it; elsewhere an interpreter
// that left the process group of its parent lives on until its limit of
// processor time.
func runTiedToParent(cmd *exec.Cmd, c *child) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	c.runs(cmd.Process.Pid)
	return collect(cmd, c)
}
