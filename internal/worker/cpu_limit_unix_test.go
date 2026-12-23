//go:build unix

package worker

import (
	"syscall"
	"testing"
)

func cpuRlimit(t *testing.T) syscall.Rlimit {
	t.Helper()
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_CPU, &limit); err != nil {
		t.Fatal(err)
	}
	return limit
}

// The limit on processor time is what the process used so far and the share
// of the function about to run, for each invocation: the same share leaves
// it as it is, and another share moves it.
func TestTheProcessorTimeLimitFollowsEachInvocation(t *testing.T) {
	const hour = 3600
	setCPULimit(hour)
	first := cpuRlimit(t)
	if first.Max < 3*hour {
		t.Skipf("the hard limit on processor time is %d seconds", first.Max)
	}
	setCPULimit(hour)
	if again := cpuRlimit(t); again.Cur < first.Cur || again.Cur > first.Cur+1 || again.Max != first.Max {
		t.Fatalf("the same share moved the limit from %+v to %+v", first, again)
	}
	setCPULimit(2 * hour)
	if moved := cpuRlimit(t); moved.Cur < min(first.Cur+hour, first.Max) || moved.Cur > min(first.Cur+hour+1, first.Max) || moved.Max != first.Max {
		t.Fatalf("a share of another hour moved the limit from %+v to %+v", first, moved)
	}
}
