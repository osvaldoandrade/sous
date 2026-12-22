package runtime

import (
	"testing"
	"time"
)

// The outcome says when the runtime took the invocation, how long it took,
// and how much of that went to having the code compiled: compiling it the
// first time, finding it in the cache the times after.
func TestTheOutcomeSaysWhereTheTimeWent(t *testing.T) {
	runner := New(Wiring{Code: NewCodeCache(DefaultCodeCacheBytes)}, nil)
	raw := statefulBundle(t) // function.js and a module it imports
	for i, want := range []struct{ hits, misses int }{{0, 2}, {2, 0}} {
		before := time.Now()
		out := runner.Execute(t.Context(), raw, invocationReq("api", map[string]any{"n": i}, time.Now().Add(5*time.Second)))
		if out.Status != "success" {
			t.Fatalf("run %d = %s %+v", i, out.Status, out.Error)
		}
		timing := out.Timing
		if timing.Started.Before(before) || timing.Started.After(time.Now()) {
			t.Fatalf("run %d started at %v, not between %v and now", i, timing.Started, before)
		}
		if timing.Compile <= 0 || timing.Ran < timing.Compile || timing.Ran > time.Since(before) {
			t.Fatalf("run %d: compiled for %v of %v", i, timing.Compile, timing.Ran)
		}
		if timing.CodeHits != want.hits || timing.CodeMisses != want.misses {
			t.Fatalf("run %d found %d programs compiled and compiled %d, want %d and %d", i, timing.CodeHits, timing.CodeMisses, want.hits, want.misses)
		}
	}

	// A runtime that compiles nothing says how long it took all the same.
	out := runner.Execute(t.Context(), []byte("not a bundle"), invocationReq("api", nil, time.Now().Add(5*time.Second)))
	if out.Timing.Ran <= 0 || out.Timing.Started.IsZero() || out.Timing.Compile != 0 || out.Timing.CodeMisses != 0 {
		t.Fatalf("a bundle that cannot be read took %+v", out.Timing)
	}
}
