//go:build unix

package python

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// A descriptor the server holds without close-on-exec, as one its own parent
// left it, does not reach the interpreter: the interpreter holds the two ends
// of the bridge, and no descriptor of the file the server holds. Descriptors
// the interpreter opens for itself, which some builds of Python do, are its
// own.
func TestTheInterpreterHoldsNoDescriptorItInherited(t *testing.T) {
	skipIfNoPython3(t)
	fd, file := inheritable(t)
	src := fmt.Sprintf(`
import os
def handler(event, ctx):
    found = []
    for fd in range(3, %d):
        try:
            st = os.fstat(fd)
            found.append([fd, st.st_dev, st.st_ino])
        except OSError:
            pass
    return found
`, fd+64)
	bundle := buildPyBundle(t, defaultManifest(), src)
	// A kept interpreter holds no more for its next invocation.
	outs := append([]rt.ExecutionOutput{bridgeRunner(newDoubles(t), 0).Execute(t.Context(), bundle, defaultInvocation(10*time.Second))},
		keptOutcomes(t, t.Context(), keptRunner(t, newDoubles(t), 0), bundle, 10*time.Second)...)
	for _, out := range outs {
		var found [][3]uint64
		body(t, out, &found)
		held := map[uint64]bool{}
		for _, d := range found {
			held[d[0]] = true
			if d[0] == uint64(fd) || (d[1] == file.dev && d[2] == file.ino) {
				t.Fatalf("the interpreter holds descriptor %d of the file the server holds at %d (all it holds above its standard streams: %v)", d[0], fd, found)
			}
		}
		if !held[bridgeReadFD] || !held[bridgeWriteFD] {
			t.Fatalf("the interpreter holds %v above its standard streams, without both ends of the bridge", found)
		}
	}
}

// fileID names a file by its device and inode.
type fileID struct{ dev, ino uint64 }

// inheritable opens a file of the test in its process as a descriptor
// without close-on-exec, numbered 100 or above, as the descriptors a parent
// leaves a server come, and closes it when the test ends. It returns the
// descriptor and the file it names. The number keeps it clear of the bridge,
// which the interpreter gets at 3 and 4 over whatever was there.
func inheritable(t *testing.T) (int, fileID) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "held")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	low, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(low) }()
	// F_DUPFD makes the lowest free descriptor from 100 on, which, unlike
	// F_DUPFD_CLOEXEC, a process it starts inherits.
	fd, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(low), syscall.F_DUPFD, 100)
	if errno != 0 {
		t.Fatal(errno)
	}
	t.Cleanup(func() { _ = syscall.Close(int(fd)) })
	var st syscall.Stat_t
	if err := syscall.Fstat(int(fd), &st); err != nil {
		t.Fatal(err)
	}
	return int(fd), fileID{dev: uint64(st.Dev), ino: st.Ino} //nolint:unconvert // Dev is int32 on darwin and uint64 on linux
}
