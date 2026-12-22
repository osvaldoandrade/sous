//go:build unix

package worker

import (
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
)

// cpuLimit is the processor time the function now running may still use.
var cpuLimit struct {
	once    sync.Once
	seconds atomic.Int64
}

// setCPULimit has the operating system stop this process once the function
// it is about to run has used that much processor time. The timeout of a
// function ends it sooner in every ordinary case; this is for the process
// that the timeout fails to end, and it covers everything the process
// starts.
//
// The limit is on the whole life of the process, so it is set anew for each
// function the process runs: what it has used so far, and the function's
// share on top. At the limit the system sends a signal, which the Go runtime
// would otherwise ignore, and this process ends itself on it.
func setCPULimit(seconds int) {
	if seconds <= 0 {
		return
	}
	cpuLimit.seconds.Store(int64(seconds))
	cpuLimit.once.Do(func() {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, syscall.SIGXCPU)
		go func() {
			<-signals
			fmt.Fprintf(os.Stderr, "worker: the function used its %d seconds of processor time\n", cpuLimit.seconds.Load())
			os.Exit(exitCPU)
		}()
	})
	var used syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &used)
	soFar := wholeSeconds(used.Utime) + wholeSeconds(used.Stime) + 1
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_CPU, &limit); err != nil {
		return
	}
	// Only the soft limit moves. A hard limit could never be raised again
	// for the next function.
	limit.Cur = soFar + uint64(seconds)
	if limit.Cur > limit.Max {
		limit.Cur = limit.Max
	}
	_ = syscall.Setrlimit(syscall.RLIMIT_CPU, &limit)
}

// wholeSeconds is the whole seconds of a span of processor time.
func wholeSeconds(tv syscall.Timeval) uint64 {
	if tv.Sec < 0 {
		return 0
	}
	return uint64(tv.Sec)
}

// ownGroup starts the process in a group of its own, so that it and whatever
// it starts can be ended together.
func ownGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// killGroup ends the process and whatever it started.
func killGroup(pid int) {
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}
