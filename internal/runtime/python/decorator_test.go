package python

import (
	"strings"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// The handler is the function @cs.handler marks, whatever its name, or else
// the function named handler. function.py that marks two, or has neither,
// fails to load by name.
func TestTheHandlerIsTheFunctionCsHandlerMarks(t *testing.T) {
	skipIfNoPython3(t)
	for name, tc := range map[string]struct {
		src string
		// body is the answer of a function that loads, says what one that
		// does not fails with.
		body, says string
	}{
		"a marked function of another name": {src: `
import cs
def handler(event, ctx):
    return "the function named handler"
@cs.handler
def respond(event, ctx):
    return "marked " + event["name"]
`, body: `"marked world"`},
		"the function named handler, marked": {src: `
import cs
@cs.handler
def handler(event, ctx):
    return "marked"
`, body: `"marked"`},
		"the function named handler": {src: `
def handler(event, ctx):
    return "named"
`, body: `"named"`},
		"two marked functions": {src: `
import cs
@cs.handler
def one(event, ctx):
    return 1
@cs.handler
def two(event, ctx):
    return 2
`, says: "INVALID_HANDLER: function.py marks 2 functions with @cs.handler (one, two): mark one"},
		"neither": {src: `
def main(event, ctx):
    return {}
`, says: "INVALID_HANDLER: function.py defines no handler"},
		"a mark on what is not a function": {src: `
import cs
cs.handler(3)
`, says: "TypeError: cs.handler marks a function"},
	} {
		t.Run(name, func(t *testing.T) {
			out := bridgeRunner(newDoubles(t), 0).Execute(t.Context(), buildPyBundle(t, defaultManifest(), tc.src), defaultInvocation(5*time.Second))
			if tc.says == "" {
				if out.Status != "success" || out.Result == nil || out.Result.Body != tc.body {
					t.Fatalf("outcome = %s %+v %+v, want the answer %s", out.Status, out.Result, out.Error, tc.body)
				}
				return
			}
			if e := out.Error; out.Status != "error" || e == nil || e.Type != rt.ErrorTypeException || out.ResolvedCode != cserrors.CSRuntimeException ||
				!strings.Contains(e.Message, tc.says) {
				t.Fatalf("outcome = %s %+v (%s), want an Exception that says %q", out.Status, out.Error, out.ResolvedCode, tc.says)
			}
		})
	}
}
