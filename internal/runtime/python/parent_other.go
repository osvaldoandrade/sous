//go:build !linux

package python

import "os/exec"

// runTiedToParent runs the interpreter. Only Linux can end a child with the
// process that started it; elsewhere an interpreter that left the process
// group of its parent lives on until its limit of processor time.
func runTiedToParent(cmd *exec.Cmd) error {
	return cmd.Run()
}
