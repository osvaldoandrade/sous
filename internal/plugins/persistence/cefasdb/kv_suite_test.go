package cefasdb

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func testKVIncr(t *testing.T, a, b *Store) {
	ctx, one, two := context.Background(), newTenant(), newTenant()
	if n := must(a.KVIncr(ctx, one, "c", 1, 0)); n != 1 {
		t.Fatalf("a new counter = %d", n)
	}
	if n := must(b.KVIncr(ctx, one, "c", 41, 0)); n != 42 {
		t.Fatalf("41 more = %d", n)
	}
	if n := must(a.KVIncr(ctx, one, "c", -50, 0)); n != -8 {
		t.Fatalf("50 less = %d", n)
	}
	if v := must(b.KVGet(ctx, one, "c")); v != "-8" {
		t.Fatalf("the counter holds %q", v)
	}
	if n := must(b.KVIncr(ctx, two, "c", 1, 0)); n != 1 {
		t.Fatalf("the counter of another tenant = %d", n)
	}

	check(t, a.KVSet(ctx, one, "text", `"one"`, 0))
	if _, err := a.KVIncr(ctx, one, "text", 1, 0); !errors.Is(err, domain.ErrKVNotInteger) || codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("a value that is not an integer: %v", err)
	}
	check(t, a.KVSet(ctx, one, "top", "9007199254740991", 0))
	if _, err := a.KVIncr(ctx, one, "top", 1, 0); !errors.Is(err, domain.ErrKVRange) {
		t.Fatalf("past the largest integer: %v", err)
	}
	if v := must(a.KVGet(ctx, one, "top")); v != "9007199254740991" {
		t.Fatalf("a refused increment wrote %q", v)
	}

	// A counter lives as long as its creation says, and starts again once it
	// expired.
	if n := must(a.KVIncr(ctx, one, "window", 1, time.Minute)); n != 1 {
		t.Fatalf("a counter with a lifetime = %d", n)
	}
	if n := must(b.KVIncr(ctx, one, "window", 1, time.Hour)); n != 2 {
		t.Fatalf("its second increment = %d", n)
	}
	if v := must(later(b, 2*time.Minute).KVGet(ctx, one, "window")); v != "" {
		t.Fatalf("the counter took the lifetime of a later increment: %q", v)
	}
	if n := must(later(a, 2*time.Minute).KVIncr(ctx, one, "window", 1, 0)); n != 1 {
		t.Fatalf("an expired counter = %d", n)
	}
	if _, err := a.KVIncr(ctx, "", "c", 1, 0); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("without a tenant: %v", err)
	}
}

func testKVSetIf(t *testing.T, a, b *Store) {
	ctx, one := context.Background(), newTenant()
	absent := domain.KVCondition{Absent: true}
	equals := func(s string) domain.KVCondition { return domain.KVCondition{Equals: &s} }
	for _, step := range []struct {
		name  string
		store *Store
		value string
		cond  domain.KVCondition
		want  bool
	}{
		{"absent, on no value", a, `{"owner":"a"}`, absent, true},
		{"absent, on a value", b, `{"owner":"b"}`, absent, false},
		{"equals, as JSON", b, `{"owner":"c"}`, equals(`{ "owner": "a" }`), true},
		{"equals another value", a, `{"owner":"d"}`, equals(`{"owner":"a"}`), false},
	} {
		if wrote := must(step.store.KVSetIf(ctx, one, "lock", step.value, step.cond, time.Minute)); wrote != step.want {
			t.Fatalf("%s: wrote %v", step.name, wrote)
		}
	}
	if v := must(a.KVGet(ctx, one, "lock")); v != `{"owner":"c"}` {
		t.Fatalf("the lock holds %q", v)
	}
	// A lock that expired is taken again.
	if wrote := must(later(b, 2*time.Minute).KVSetIf(ctx, one, "lock", `{"owner":"e"}`, absent, 0)); !wrote {
		t.Fatal("an expired lock was not taken")
	}
	if wrote := must(a.KVSetIf(ctx, one, "missing", "1", equals("1"), 0)); wrote {
		t.Fatal("a key without a value equals a value")
	}
	if _, err := a.KVSetIf(ctx, one, "lock", "1", domain.KVCondition{}, 0); !errors.Is(err, domain.ErrKVCondition) || codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("without a condition: %v", err)
	}
	if _, err := a.KVSetIf(ctx, "", "lock", "1", absent, 0); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("without a tenant: %v", err)
	}
}

// incrementsAtOnce has workers add 1 to one counter each times at once,
// through the stores in turn, and checks that every increment counted: the
// counter ends at workers*each, and each increment saw a sum of its own. An
// increment that gave up while the key kept changing is made again, as a
// function would; how often that happened is logged.
func incrementsAtOnce(t *testing.T, stores []*Store, workers, each int) {
	t.Helper()
	ctx, tenant := context.Background(), newTenant()
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		sums      []int64
		conflicts int
	)
	for w := range workers {
		s := stores[w%len(stores)]
		wg.Go(func() {
			for range each {
				for {
					n, err := s.KVIncr(ctx, tenant, "hits", 1, 0)
					if errors.Is(err, domain.ErrKVConflict) {
						mu.Lock()
						conflicts++
						mu.Unlock()
						continue
					}
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					sums = append(sums, n)
					mu.Unlock()
					break
				}
			}
		})
	}
	wg.Wait()
	total := int64(workers * each)
	if v := must(stores[0].KVGet(ctx, tenant, "hits")); v != strconv.FormatInt(total, 10) {
		t.Fatalf("%d workers adding 1 %d times each made %s, want %d", workers, each, v, total)
	}
	slices.Sort(sums)
	for i, n := range sums {
		if n != int64(i+1) {
			t.Fatalf("two increments saw the sum %d", n)
		}
	}
	if conflicts > 0 {
		t.Logf("%d increments gave up and were made again", conflicts)
	}
}

func testKVIncrementsAtOnce(t *testing.T, a, b *Store) {
	incrementsAtOnce(t, []*Store{a, b}, 8, 20)
}

// Of writes at once that take a key nobody holds, one does.
func testKVSetIfAtOnce(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	var wg sync.WaitGroup
	wins := make(chan bool, 16)
	for w := range 16 {
		s := []*Store{a, b}[w%2]
		wg.Go(func() {
			wrote, err := s.KVSetIf(ctx, tenant, "lock", strconv.Itoa(w), domain.KVCondition{Absent: true}, time.Minute)
			if err != nil {
				t.Error(err)
			}
			wins <- wrote
		})
	}
	wg.Wait()
	close(wins)
	won := 0
	for w := range wins {
		if w {
			won++
		}
	}
	if won != 1 {
		t.Fatalf("%d writers took the lock", won)
	}
}
