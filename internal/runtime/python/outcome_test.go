package python

import (
	"context"
	"fmt"
	"strings"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// An interpreter that could not be closed off fails by name, with why.
func TestAnInterpreterThatCannotBeIsolatedFailsByName(t *testing.T) {
	run := &interpreterRun{stderrTail: &tailBuffer{max: 1024}}
	_, _ = run.stderrTail.Write([]byte("whatever the program wrote\n"))
	var out rt.ExecutionOutput
	refused := fmt.Errorf("%w: starting the sandbox: operation not permitted", ErrIsolationUnavailable)
	r := NewRunner(nil, nil, 0, 0, 0)
	host := rt.NewHost(context.Background(), r.services(), defaultManifest().Capabilities, defaultInvocation(0))
	r.settle(context.Background(), &out, host, run, &ending{session: &session{}, err: refused})
	if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeIsolationUnavailable || out.ResolvedCode != cserrors.CSRuntimeException {
		t.Fatalf("outcome = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if !strings.Contains(out.Error.Message, "operation not permitted") || strings.Contains(out.Error.Message, "whatever") {
		t.Fatalf("message = %q", out.Error.Message)
	}
}
