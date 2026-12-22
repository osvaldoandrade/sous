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
	run := &interpreterRun{stdout: &boundedBuffer{max: 1024}, stderr: &boundedBuffer{max: 1024}}
	_, _ = run.stderr.Write([]byte("whatever the program wrote\n"))
	var out rt.ExecutionOutput
	refused := fmt.Errorf("%w: starting the sandbox: operation not permitted", ErrIsolationUnavailable)
	NewRunner(nil, nil, 0, 0, 0).settle(context.Background(), &out, run, refused)
	if out.Status != "error" || out.Error == nil || out.Error.Type != ErrorTypeIsolationUnavailable || out.ResolvedCode != cserrors.CSRuntimeException {
		t.Fatalf("outcome = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if !strings.Contains(out.Error.Message, "operation not permitted") || strings.Contains(out.Error.Message, "whatever") {
		t.Fatalf("message = %q", out.Error.Message)
	}
}
