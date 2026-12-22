package invocation

import "context"

// Tracer marks the reads of the storage that the resolutions of invocations
// make, for whoever follows an invocation through them: each read is a span
// of its own, a child of what ctx carries. A read a cache answers is none.
type Tracer interface {
	// Span begins the span name; the returned function ends it with the
	// error the read returned.
	Span(ctx context.Context, name string) (context.Context, func(error))
}

// noTrace marks nothing.
type noTrace struct{}

func (noTrace) Span(ctx context.Context, _ string) (context.Context, func(error)) {
	return ctx, func(error) {}
}

// traced reads within the budget of r, in a span named for step.
func traced[V any](ctx context.Context, r *Resolver, step Step, read func(context.Context) (V, error)) (V, error) {
	ctx, end := r.trace.Span(ctx, readSpan(step))
	v, err := readWithin(ctx, r.budget, read)
	end(err)
	return v, err
}

// readSpan names the span of the read of step.
func readSpan(step Step) string { return "cs.read." + string(step) }
