package runtime

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/runtime/egress"
)

// egressCtxKey is the context key the runtimes use to thread a
// per-activation egress.Matcher into cs.http.fetch without changing the
// Execute signature. cs-invoker-pool tags the context after loading
// the tenant policy; HostCheck reads it.
type egressCtxKey struct{}

// WithEgressMatcher returns ctx tagged with m. Passing a nil matcher
// is a no-op so callers can safely defer to the legacy
// "manifest http.allowHosts + private-IP block" guardrails when no
// policy is loaded.
func WithEgressMatcher(ctx context.Context, m *egress.Matcher) context.Context {
	if m == nil {
		return ctx
	}
	return context.WithValue(ctx, egressCtxKey{}, m)
}

// EgressMatcherFromContext returns the tenant egress matcher stamped by
// WithEgressMatcher, or nil. Every runtime applies it through HostCheck.
func EgressMatcherFromContext(ctx context.Context) *egress.Matcher {
	m, _ := ctx.Value(egressCtxKey{}).(*egress.Matcher)
	return m
}
