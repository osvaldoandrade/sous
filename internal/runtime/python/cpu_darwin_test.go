package python

import (
	"errors"

	"golang.org/x/sys/unix"
)

// awaitEnd waits for the child pid to end, and leaves it uncollected, for the
// tests that measure interpreters with a clock of their own. The runner
// measures nothing on this system.
func awaitEnd(pid int) error {
	kq, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(kq) }()
	var change unix.Kevent_t
	unix.SetKevent(&change, pid, unix.EVFILT_PROC, unix.EV_ADD|unix.EV_ONESHOT)
	change.Fflags = unix.NOTE_EXIT
	changes := []unix.Kevent_t{change}
	for {
		_, err := unix.Kevent(kq, changes, make([]unix.Kevent_t, 1), nil)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
