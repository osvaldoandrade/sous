package python

import (
	"context"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A function that failed for a reason of its own failed with an exception,
// whatever it wrote on stderr before: only a refusal of the platform that
// ended the function is a capability denial.
func TestWhatAPythonFunctionWritesDoesNotClassifyItsFailure(t *testing.T) {
	skipIfNoPython3(t)
	cases := map[string]string{
		"a log line that names a denial": `
import sys
sys.stderr.write("previous attempt: CS_RUNTIME_CAPABILITY_DENIED\n")
raise ValueError("bad input")
`,
		"a refusal it caught before failing otherwise": `
import subprocess, sys
try:
    subprocess.Popen(["/bin/echo", "hi"])
except PermissionError as e:
    print(e, file=sys.stderr)
raise ValueError("bad input")
`,
		"an exit after naming a denial": `
import sys
print("CS_RUNTIME_CAPABILITY_DENIED", file=sys.stderr)
sys.exit(1)
`,
	}
	for name, src := range cases {
		t.Run(name, func(t *testing.T) {
			r := NewRunner(nil, nil, 0, 0, 0)
			out := r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(5*time.Second))
			if out.Status != "error" || out.Error == nil || out.Error.Type != "Exception" || out.ResolvedCode != cserrors.CSRuntimeException {
				t.Fatalf("outcome = %s %+v (%s), want error Exception (%s)", out.Status, out.Error, out.ResolvedCode, cserrors.CSRuntimeException)
			}
		})
	}
}

// A refusal the function let through is a capability denial, also when it
// was caught and raised again.
func TestARefusalThatEndsAPythonFunctionIsADenial(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import subprocess
try:
    subprocess.Popen(["/bin/echo", "hi"])
except PermissionError:
    raise
`
	r := NewRunner(nil, nil, 0, 0, 0)
	out := r.Execute(context.Background(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(5*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != "CapabilityDenied" || out.ResolvedCode != cserrors.CSRuntimeCapDenied {
		t.Fatalf("outcome = %s %+v (%s), want error CapabilityDenied", out.Status, out.Error, out.ResolvedCode)
	}
}
