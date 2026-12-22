//go:build unix

package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/runtime"
)

// A caller that goes away the moment its process took the invocation still
// stops the function: the word reaches the runtime, which stops the function
// and answers, however close to the start of the invocation it comes. The
// process is not left to run the function until it is ended.
func TestACancellationAtTheStartReachesTheFunction(t *testing.T) {
	var cancelRun atomic.Pointer[context.CancelFunc]
	h := newHarness(t, func(c *Config) {
		started := c.Started
		c.Started = func(how string) {
			started(how)
			// Started is told once the process took the invocation.
			if cancel := cancelRun.Load(); cancel != nil {
				(*cancel)()
			}
		}
	})
	raw := jsBundle(t, 64, `export default function() { for (;;) {} }`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cancelRun.Store(&cancel)
	began := time.Now()
	out := h.run(ctx, t, jobFor("acme", raw, 64, 10*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeCanceled {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if reasons := h.reasons(); len(reasons) != 0 {
		t.Fatalf("the process did not stop the function when told so right after it took the invocation: it was ended after %v (%v)", time.Since(began), reasons)
	}
}
