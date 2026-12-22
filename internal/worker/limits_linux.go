//go:build linux

package worker

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// preferAsVictim tells the kernel that, when the machine or the container
// runs out of memory, this process is to go before the invoker that started
// it. A process may always make itself the likelier choice.
//
// Only a higher value is written: a process without privileges may raise its
// score but not lower it, and a container may already have set it higher
// (Kubernetes does for most pods), in which case it stays as it is.
func preferAsVictim() {
	const path, victim = "/proc/self/oom_score_adj", 500
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	if current, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && current >= victim {
		return
	}
	// The file is the kernel's, so it is opened as it is, never created.
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return
	}
	_, _ = f.WriteString(strconv.Itoa(victim))
	_ = f.Close()
}

// Protect makes this process one that other processes of the same user
// cannot look into: its entries under /proc (open files, environment,
// memory) belong to root from here on, and no debugger of the same user may
// attach to it. Code of functions runs as the same user as the server, and
// cs-python functions can open files under /proc; without this, a function
// could read the server's credentials from its environment, or open the
// pipes between the invoker and the processes of other functions and read
// or forge what passes there.
//
// A process gives up its core dumps with it. It must have written to its own
// /proc entries, such as oom_score_adj, before.
func Protect() {
	_ = unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0)
}
