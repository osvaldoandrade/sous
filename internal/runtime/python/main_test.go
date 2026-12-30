package python

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	goruntime "runtime"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// envStartsAnInterpreter makes the test binary start an isolated interpreter
// that waits, and wait for it, in place of running the tests: one that runs
// its function, with 1, or one kept after it answered, with kept. With
// function, or kept function for a runner that keeps its interpreter, it
// starts the interpreter of the function.py in envFunction as the user of the
// tests, and says on its standard output how the invocation ended.
const envStartsAnInterpreter = "CS_PYTHON_TEST_STARTS_AN_INTERPRETER"

// envFunction is the function.py of the interpreter the test binary starts
// with envStartsAnInterpreter set to function or kept function.
const envFunction = "CS_PYTHON_TEST_FUNCTION"

// envRequireIsolation makes the tests of the isolation fail, instead of
// skipping, where this system cannot run interpreters in namespaces of their
// own. The CI sets it on Linux.
const envRequireIsolation = "SOUS_REQUIRE_PYTHON_ISOLATION"

// The runner starts the test binary again to build the sandbox of an
// isolated interpreter, as it starts cs-server.
func TestMain(m *testing.M) {
	RunIfSandbox()
	switch os.Getenv(envStartsAnInterpreter) {
	case "1":
		out := New(rt.Wiring{IsolatePython: true}).Execute(context.Background(), probeBundle("import time\ntime.sleep(60)\n"), defaultInvocation(60*time.Second))
		fmt.Fprintf(os.Stderr, "the interpreter ended: %s %+v\n", out.Status, out.Error)
		os.Exit(1)
	case "kept":
		// The interpreter answers, and is kept until the process ends.
		out := New(rt.Wiring{IsolatePython: true, KeepPython: true}).Execute(context.Background(), probeBundle("def handler(event, ctx):\n    return {}\n"), defaultInvocation(60*time.Second))
		fmt.Fprintf(os.Stderr, "the interpreter answered: %s %+v\n", out.Status, out.Error)
		time.Sleep(60 * time.Second)
		os.Exit(1)
	case "function", "kept function":
		r := New(rt.Wiring{KeepPython: os.Getenv(envStartsAnInterpreter) == "kept function"})
		out := r.Execute(context.Background(), probeBundle(os.Getenv(envFunction)), defaultInvocation(20*time.Second))
		fmt.Println(out.Status)
		time.Sleep(60 * time.Second)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// isolation is why this system cannot run an interpreter in namespaces of its
// own, or nil when it can.
var isolation = sync.OnceValue(func() error {
	if goruntime.GOOS != "linux" {
		return errors.New("namespaces are Linux's: elsewhere a cs-python interpreter runs as the user of the server")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		return err
	}
	out := New(rt.Wiring{IsolatePython: true}).Execute(context.Background(), probeBundle("def handler(event, ctx):\n    return {}\n"), defaultInvocation(10*time.Second))
	switch {
	case out.Status == "success":
		return nil
	case out.Error != nil:
		return fmt.Errorf("%s: %s", out.Error.Type, out.Error.Message)
	}
	return fmt.Errorf("an isolated interpreter ended with %s", out.Status)
})

// requireIsolation skips the test where this system cannot run an
// interpreter in namespaces of its own, and fails it there when
// envRequireIsolation is set.
func requireIsolation(t *testing.T) {
	t.Helper()
	skipIfNoPython3(t)
	err := isolation()
	if err == nil {
		return
	}
	if os.Getenv(envRequireIsolation) != "" && goruntime.GOOS == "linux" {
		t.Fatalf("%s is set and this system cannot isolate a cs-python interpreter: %v", envRequireIsolation, err)
	}
	t.Skipf("this system cannot run a cs-python interpreter in namespaces of its own: %v", err)
}

// testRunner is the runner the tests of the runtime use: one that runs each
// interpreter in namespaces of its own where this system can, as an invoker
// does by default, and as the user of the tests elsewhere. Zero caps are the
// defaults.
func testRunner(maxResultBytes, maxErrorBytes, maxLogBytes int) *Runner {
	return New(rt.Wiring{
		MaxResultBytes: maxResultBytes, MaxErrorBytes: maxErrorBytes, MaxLogBytes: maxLogBytes,
		IsolatePython: isolation() == nil,
	})
}

// probeBundle is the bundle of a function whose code is src, built without a
// test to report to.
func probeBundle(src string) []byte {
	manifest, err := json.Marshal(defaultManifest())
	if err != nil {
		panic(err)
	}
	b, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": manifest, entryFile: []byte(src)})
	if err != nil {
		panic(err)
	}
	return b
}
