//go:build linux

package python

import (
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

// systemCPUMeter is what the runner measures interpreters with: what an
// interpreter says of its own processor time does not count.
func systemCPUMeter() *cpuMeter {
	return &cpuMeter{clock: processCPUTime, awaitEnd: awaitEnd}
}

// processCPUTime reads the clock of processor time of the process pid, which
// counts what all its threads ran, those that ended too, in nanoseconds. A
// process needs no permission to read it.
func processCPUTime(pid int) (time.Duration, error) {
	// The number of the clock of a process, as clock_getcpuclockid(3) makes
	// it: the complement of the process number, above three bits that say
	// which clock; 2 is the time the scheduler gave the whole process.
	const scheduled = 2
	var now unix.Timespec
	//nolint:gosec // G115: a process number has at most 22 bits.
	if err := unix.ClockGettime(int32(^pid<<3|scheduled), &now); err != nil {
		return 0, err
	}
	return time.Duration(now.Nano()), nil
}

// awaitEnd waits for the child pid to end, and leaves it uncollected.
func awaitEnd(pid int) error {
	for {
		err := unix.Waitid(unix.P_PID, pid, nil, unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
