package python

import (
	"errors"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"testing"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// The probe starts an interpreter as those of functions start: in namespaces
// of its own where this system has them, as the user of the tests
// elsewhere. It succeeds where a function would run.
func TestTheProbeRunsAnInterpreterWhereFunctionsRun(t *testing.T) {
	skipIfNoPython3(t)
	isolate := isolation() == nil
	if err := New(rt.Wiring{IsolatePython: isolate}).Probe(t.Context()); err != nil {
		t.Fatalf("Probe of a runner that isolates %v = %v", isolate, err)
	}
}

// Where the system refuses the namespaces, the probe fails as a function
// would, and says what was refused.
func TestTheProbeSaysWhyTheNamespacesWereRefused(t *testing.T) {
	skipIfNoPython3(t)
	if goruntime.GOOS != "linux" || isolation() == nil {
		t.Skip("this system runs cs-python interpreters in namespaces of their own, or has none")
	}
	err := New(rt.Wiring{IsolatePython: true}).Probe(t.Context())
	if !errors.Is(err, ErrIsolationUnavailable) {
		t.Fatalf("Probe = %v, want ErrIsolationUnavailable", err)
	}
	t.Logf("the probe says: %v", err)
}

// Without a python3 there is no interpreter to start: the probe says so in a
// way its caller can tell apart from a refusal of the namespaces.
func TestTheProbeSaysThatThereIsNoPython3(t *testing.T) {
	r := New(rt.Wiring{IsolatePython: true})
	r.python3Path = filepath.Join(t.TempDir(), "python3")
	err := r.Probe(t.Context())
	if !errors.Is(err, exec.ErrNotFound) || errors.Is(err, ErrIsolationUnavailable) {
		t.Fatalf("Probe without python3 = %v, want exec.ErrNotFound", err)
	}
}
