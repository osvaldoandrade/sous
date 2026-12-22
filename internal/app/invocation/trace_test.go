package invocation

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// spans is a Tracer that keeps the names of the spans it began and how each
// ended.
type spans struct{ began, failed []string }

func (s *spans) Span(ctx context.Context, name string) (context.Context, func(error)) {
	s.began = append(s.began, name)
	return ctx, func(err error) {
		if err != nil {
			s.failed = append(s.failed, name)
		}
	}
}

// Each read of the storage that a resolution makes is a span of its own,
// named for what it reads; what a cache answers is not a read.
func TestTheReadsOfAResolutionAreTraced(t *testing.T) {
	store := newMemStore("code")
	trace := &spans{}
	resolver := NewReadingResolver(store, mapCache{}, Reading{Trace: trace})
	target, err := resolver.Resolve(context.Background(), invocationOf(domain.Ref{Function: "pay", Alias: "prod"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.Code(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	if want := []string{"cs.read.function", "cs.read.alias", "cs.read.version", "cs.read.bundle"}; !slices.Equal(trace.began, want) {
		t.Fatalf("the spans are %v, want %v", trace.began, want)
	}
	// The bundle is in the cache now.
	trace.began = nil
	if _, err := resolver.Code(context.Background(), target); err != nil || len(trace.began) != 0 {
		t.Fatalf("a bundle in the cache was read: %v, %v", trace.began, err)
	}
	// A read that fails ends its span with its error.
	store.down = errors.New("down")
	if _, err := resolver.Resolve(context.Background(), invocationOf(domain.Ref{Function: "pay", Alias: "prod"})); err == nil {
		t.Fatal("the resolution did not fail")
	}
	if !slices.Equal(trace.failed, []string{"cs.read.function"}) {
		t.Fatalf("the failed spans are %v", trace.failed)
	}
}
