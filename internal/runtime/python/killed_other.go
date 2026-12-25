//go:build !unix

package python

import "os"

// killed is false: a system without signals ends no process with SIGKILL.
func killed(*os.ProcessState) bool { return false }
