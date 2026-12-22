//go:build unix

package python

import (
	"fmt"
	"reflect"
	"syscall"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// A descriptor the server holds without close-on-exec, as one its own parent
// left it, does not reach the interpreter: the interpreter holds its standard
// streams and the two ends of the bridge, and nothing else.
func TestTheInterpreterHoldsNoDescriptorItInherited(t *testing.T) {
	skipIfNoPython3(t)
	fd := inheritable(t)
	src := fmt.Sprintf(`
import os
def handler(event, ctx):
    found = []
    for fd in range(3, %d):
        try:
            os.fstat(fd)
            found.append(fd)
        except OSError:
            pass
    return found
`, fd+64)
	bundle := buildPyBundle(t, defaultManifest(), src)
	// A kept interpreter holds no more for its next invocation.
	outs := append([]rt.ExecutionOutput{bridgeRunner(newDoubles(t), 0).Execute(t.Context(), bundle, defaultInvocation(10*time.Second))},
		keptOutcomes(t, t.Context(), keptRunner(t, newDoubles(t), 0), bundle, 10*time.Second)...)
	for _, out := range outs {
		var found []int
		body(t, out, &found)
		if want := []int{bridgeReadFD, bridgeWriteFD}; !reflect.DeepEqual(found, want) {
			t.Fatalf("the interpreter holds the descriptors %v above its standard streams, want %v (the server holds %d)", found, want, fd)
		}
	}
}

// inheritable opens /dev/null in the process of the test as a descriptor
// without close-on-exec, numbered 100 or above, as the descriptors a parent
// leaves a server come, and closes it when the test ends. The number keeps it
// clear of the bridge, which the interpreter gets at 3 and 4 over whatever
// was there.
func inheritable(t *testing.T) int {
	t.Helper()
	low, err := syscall.Open("/dev/null", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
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
	return int(fd)
}
