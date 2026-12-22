package runtime

import (
	"context"
	"time"
)

// Timing says where the time of an invocation went in the runtime that ran
// it, for whoever measures the stages of invocations. It travels with the
// outcome, also from the process of a function to the invoker.
type Timing struct {
	// Started is when the runtime took the invocation.
	Started time.Time
	// Ran is how long the runtime took, from Started to the outcome,
	// Compile included.
	Ran time.Duration
	// Compile is how much of Ran went to having the code of the function
	// compiled: compiling it, or finding it compiled in the CodeCache. It
	// is zero for a runtime that compiles nothing.
	Compile time.Duration
	// CodeHits and CodeMisses count the lookups of the CodeCache that found
	// code compiled, and those that compiled it.
	CodeHits, CodeMisses int
}

type timingKey struct{}

// timed returns ctx carrying t, which the runtimes add what they compiled
// to (Compiling).
func timed(ctx context.Context, t *Timing) context.Context {
	return context.WithValue(ctx, timingKey{}, t)
}

// timingOf returns the Timing ctx carries, or nil.
func timingOf(ctx context.Context) *Timing {
	t, _ := ctx.Value(timingKey{}).(*Timing)
	return t
}

// Compiling marks that the runtime of the invocation of ctx looks for code
// of the function in its CodeCache, and compiles it when it is not there.
// The returned function marks the end, and says whether the code was found.
// An invocation that its Runner does not measure measures nothing.
func Compiling(ctx context.Context) (done func(found bool)) {
	return timingOf(ctx).compiling()
}

// compiling is Compiling for t; nil measures nothing. The calls of one
// invocation come one at a time.
func (t *Timing) compiling() func(found bool) {
	if t == nil {
		return func(bool) {}
	}
	began := time.Now()
	return func(found bool) {
		t.Compile += time.Since(began)
		if found {
			t.CodeHits++
		} else {
			t.CodeMisses++
		}
	}
}
