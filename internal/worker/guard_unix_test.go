//go:build unix

package worker

import (
	"runtime/metrics"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/runtime"
)

// forcedCollections counts the collections of garbage this process was
// made to do (runtime.GC, debug.FreeOSMemory).
func forcedCollections() uint64 {
	sample := []metrics.Sample{{Name: "/gc/cycles/forced:gc-cycles"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

// A process kept for a function does not collect its garbage before each
// invocation: a collection takes several times as long as a small function
// runs. It collects once what the invocations left may count, which small
// invocations take many runs to reach.
func TestAKeptProcessDoesNotCollectBeforeEveryInvocation(t *testing.T) {
	c := keptChild(t)
	run, raw := keptInvocation(t, 1<<10, 128)
	const invocations = 20
	before := forcedCollections()
	for range invocations {
		if err := c.serve(c.take(run, raw)); err != nil {
			t.Fatal(err)
		}
	}
	if forced := forcedCollections() - before; forced > 3 {
		t.Fatalf("%d invocations of a small function in a kept process made it collect its garbage %d times", invocations, forced)
	}
}

// In a kept process every invocation is held to its limit. The garbage an
// earlier invocation left gives the next one no more room: one that holds
// more than its limit is ended, however much the one before let go of.
func TestAKeptProcessHoldsEachInvocationToItsLimit(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 2 })
	// An array of 100000 numbers takes about 1.6 MB.
	raw := jsBundle(t, 32, `export default function(event) {
  const keep = [];
  for (let i = 0; i < (event.arrays || 0); i++) { keep.push(new Array(100000).fill(i)) }
  const until = Date.now() + (event.holdMs || 0); while (Date.now() < until) { if (keep.length) keep[0][0]++ }
  return { statusCode: 200, body: String(keep.length) }
}`)
	job := func(arrays, holdMS int) Job {
		j := named("acme/fn@1", jobFor("acme", raw, 32, 20*time.Second))
		j.Request.Event = map[string]any{"arrays": arrays, "holdMs": holdMS}
		return j
	}
	// Small invocations, then one that leaves about 22 MB of garbage.
	for i, j := range []Job{job(0, 0), job(0, 0), job(0, 0), job(14, 0)} {
		if out := h.run(t.Context(), t, j); out.Status != "success" {
			t.Fatalf("invocation %d = %s %+v, stopped %v", i, out.Status, out.Error, h.reasons())
		}
	}
	// About 48 MB held, with a limit of 32: less than its limit beyond
	// the garbage the last one left, more than its limit beyond nothing.
	out := h.run(t.Context(), t, job(30, 400))
	if out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeMemoryLimit {
		t.Fatalf("an invocation that holds 48 MB of its 32 = %s %+v %+v", out.Status, out.Error, out.Result)
	}
	if got := strings.Join(h.starts(), ","); got != "spare,kept,kept,kept,kept" {
		t.Fatalf("the invocations started as %s", got)
	}

	// A kept process ends an invocation that grows without end.
	grows := jsBundle(t, 32, `export default function(event) {
  if (!event.grow) { return { statusCode: 200, body: "small" } }
  const keep = [];
  for (;;) { keep.push(new Array(100000).fill(7)) }
}`)
	h = newHarness(t, func(c *Config) { c.Spare, c.Keep = 1, 2 })
	for i := range 3 {
		if out := h.run(t.Context(), t, named("acme/grows@1", jobFor("acme", grows, 32, 20*time.Second))); out.Status != "success" {
			t.Fatalf("invocation %d = %s %+v", i, out.Status, out.Error)
		}
	}
	hungry := named("acme/grows@1", jobFor("acme", grows, 32, 20*time.Second))
	hungry.Request.Event = map[string]any{"grow": true}
	if out := h.run(t.Context(), t, hungry); out.Status != "error" || out.Error == nil || out.Error.Type != runtime.ErrorTypeMemoryLimit {
		t.Fatalf("a kept process ran an invocation that grows without end to %s %+v", out.Status, out.Error)
	}
}
