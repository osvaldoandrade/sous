//go:build linux

package python

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// A sandbox that cannot be built says why, and nothing of the interpreter
// runs: also when it is its scratch directory that cannot be made, or filled
// with the files the interpreter starts with.
func TestASandboxThatCannotBeBuiltSaysWhy(t *testing.T) {
	requireIsolation(t)
	for name, tc := range map[string]struct {
		breaks func(p *sandboxPlace) error
		want   string
	}{
		"no root to build on":           {func(p *sandboxPlace) error { return os.Remove(p.root) }, "mounting the root"},
		"no scratch directory to start": {func(p *sandboxPlace) error { return os.Remove(p.work) }, "starting the sandbox"},
		"a scratch directory without a quota": {func(p *sandboxPlace) error {
			p.quota = 0
			return nil
		}, "the scratch directory has no quota"},
		"a file of the bundle that cannot be copied": {func(p *sandboxPlace) error {
			return os.WriteFile(filepath.Join(p.work, entryFile), []byte("pass\n"), 0)
		}, "copying the files the interpreter starts with"},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := newSandboxPlace(defaultScratch)
			if err != nil {
				t.Fatal(err)
			}
			defer p.remove()
			if err := tc.breaks(p); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "python3", "-I", "-S", "-c", "print('ran')")
			cmd.Dir, cmd.Env = p.workDir(), childEnv(p.workDir())
			var said strings.Builder
			cmd.Stdout, cmd.Stderr = &said, &said
			err = p.run(cmd, nil)
			if !errors.Is(err, ErrIsolationUnavailable) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("run = %v, want ErrIsolationUnavailable that says %q", err, tc.want)
			}
			if said.Len() != 0 {
				t.Fatalf("the interpreter ran: %q", said.String())
			}
		})
	}
}

// Where the kernel or the container refuses the namespaces, a function that
// is to run isolated fails by name and does not run unisolated.
func TestAFunctionFailsWhereItCannotBeIsolated(t *testing.T) {
	skipIfNoPython3(t)
	if isolation() == nil {
		t.Skip("this system runs cs-python interpreters in namespaces of their own")
	}
	src := `
def handler(event, ctx):
    return {"statusCode": 200, "headers": {}, "body": "ran"}
`
	bundle := buildPyBundle(t, defaultManifest(), src)
	kept := New(rt.Wiring{IsolatePython: true, KeepPython: true})
	defer kept.Close()
	for _, out := range []rt.ExecutionOutput{
		New(rt.Wiring{IsolatePython: true}).Execute(t.Context(), bundle, defaultInvocation(10*time.Second)),
		// A runner that keeps interpreters has none to keep.
		kept.Execute(t.Context(), bundle, defaultInvocation(10*time.Second)),
		kept.Execute(t.Context(), bundle, defaultInvocation(10*time.Second)),
	} {
		if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeIsolationUnavailable || out.Result != nil {
			t.Fatalf("outcome = %s %+v %+v, want IsolationUnavailable", out.Status, out.Error, out.Result)
		}
		if !strings.Contains(out.Error.Message, ErrIsolationUnavailable.Error()) {
			t.Fatalf("message = %q", out.Error.Message)
		}
	}
}
