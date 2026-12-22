package cache

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// clock is a time that tests move by hand.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// reads is a read of the storage that answers key times ten, and counts
// how often each key was read.
type reads map[int]int

func (r reads) of(key int) func(context.Context) (int, error) {
	return func(context.Context) (int, error) {
		r[key]++
		return key * 10, nil
	}
}

// A value is read once and kept, up to as many values as the cache holds:
// the one used longest ago goes first.
func TestACacheKeepsWhatWasReadUsedLastFirst(t *testing.T) {
	c := New[int, int](Options{Entries: 2})
	r := reads{}
	ctx := context.Background()
	for _, key := range []int{1, 2, 1, 3, 1, 2} {
		if v, err := c.Load(ctx, key, r.of(key)); err != nil || v != key*10 {
			t.Fatalf("Load(%d) = %d, %v", key, v, err)
		}
	}
	// 1 and 2 were kept; 3 pushed 2 out, as 1 had been used since; 2 came
	// back and pushed 3 out.
	if r[1] != 1 || r[2] != 2 || r[3] != 1 || c.Len() != 2 {
		t.Fatalf("reads %v with %d kept", r, c.Len())
	}
}

// A value that may change is trusted for the time the cache says, counted
// from when it began to be read.
func TestACacheTrustsAValueForItsTime(t *testing.T) {
	now := &clock{now: time.Unix(1000, 0)}
	c := New[int, int](Options{Entries: 8, TTL: time.Second, Now: now.Now})
	r := reads{}
	ctx := context.Background()
	_, _ = c.Load(ctx, 1, r.of(1))
	now.advance(999 * time.Millisecond)
	_, _ = c.Load(ctx, 1, r.of(1))
	if r[1] != 1 {
		t.Fatalf("read %d times within its time", r[1])
	}
	now.advance(time.Millisecond)
	_, _ = c.Load(ctx, 1, r.of(1))
	if r[1] != 2 {
		t.Fatalf("read %d times once its time was over", r[1])
	}
	slow := func(context.Context) (int, error) {
		now.advance(time.Second)
		return 20, nil
	}
	if _, err := c.Load(ctx, 2, slow); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Load(ctx, 2, r.of(2)); err != nil || r[2] != 1 {
		t.Fatalf("a value that took its whole time to read was trusted: %v, %d reads", err, r[2])
	}
}

// A failure is not kept, nor is anything when the cache holds nothing.
func TestACacheKeepsNoFailure(t *testing.T) {
	c := New[int, int](Options{Entries: 8})
	down := errors.New("down")
	failures := 0
	for range 2 {
		if _, err := c.Load(context.Background(), 1, func(context.Context) (int, error) { failures++; return 0, down }); !errors.Is(err, down) {
			t.Fatalf("err = %v", err)
		}
	}
	if failures != 2 || c.Len() != 0 {
		t.Fatalf("%d reads, %d kept", failures, c.Len())
	}
	r := reads{}
	for _, none := range []*Cache[int, int]{nil, New[int, int](Options{})} {
		for range 2 {
			if v, err := none.Load(context.Background(), 1, r.of(1)); v != 10 || err != nil {
				t.Fatalf("a cache that keeps nothing: %d, %v", v, err)
			}
		}
		none.Forget(func(int) bool { return true })
	}
	if r[1] != 4 {
		t.Fatalf("a cache that keeps nothing read %d times, want 4", r[1])
	}
}

// Forget removes what it matches, and a read that was under way meanwhile is
// not kept: it may have found what was forgotten.
func TestForgetLeavesNothingOfWhatItMatches(t *testing.T) {
	c := New[int, int](Options{Entries: 8})
	r := reads{}
	ctx := context.Background()
	for key := range 4 {
		_, _ = c.Load(ctx, key, r.of(key))
	}
	c.Forget(func(key int) bool { return key%2 == 0 })
	for key := range 4 {
		_, _ = c.Load(ctx, key, r.of(key))
	}
	if r[0] != 2 || r[1] != 1 || r[2] != 2 || r[3] != 1 {
		t.Fatalf("reads after Forget %v", r)
	}
	during := func(context.Context) (int, error) {
		c.Forget(func(key int) bool { return key == 9 })
		return 90, nil
	}
	if v, err := c.Load(ctx, 9, during); v != 90 || err != nil {
		t.Fatalf("Load = %d, %v", v, err)
	}
	if _, err := c.Load(ctx, 9, r.of(9)); err != nil || r[9] != 1 {
		t.Fatalf("a read under way when the key was forgotten was kept: %d reads", r[9])
	}
}

// Many invocations use a cache at once.
func TestACacheServesManyAtOnce(t *testing.T) {
	c := New[int, int](Options{Entries: 16, TTL: time.Minute})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			for j := range 200 {
				key := (i + j) % 24
				v, err := c.Load(context.Background(), key, func(context.Context) (int, error) { return key * 10, nil })
				if err != nil || v != key*10 {
					t.Errorf("Load(%d) = %d, %v", key, v, err)
				}
				if j%50 == 0 {
					c.Forget(func(k int) bool { return k == key })
				}
			}
		})
	}
	wg.Wait()
	if c.Len() > 16 {
		t.Fatalf("%d kept, at most 16", c.Len())
	}
}

// A cache counts the loads that found a value it trusted, and those that
// read: a value it did not have, one it no longer trusted, a read that
// failed. A cache that keeps nothing, or none at all, counts nothing.
func TestACacheCountsWhatItFound(t *testing.T) {
	now := &clock{now: time.Unix(1000, 0)}
	c := New[int, int](Options{Entries: 2, TTL: time.Second, Now: now.Now})
	r := reads{}
	ctx := context.Background()
	for _, key := range []int{1, 1, 2, 1} {
		if _, err := c.Load(ctx, key, r.of(key)); err != nil {
			t.Fatal(err)
		}
	}
	now.advance(2 * time.Second)
	if _, err := c.Load(ctx, 1, r.of(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Load(ctx, 3, func(context.Context) (int, error) { return 0, errors.New("down") }); err == nil {
		t.Fatal("a failed read did not fail")
	}
	if hits, misses := c.Lookups(); hits != 2 || misses != 4 {
		t.Fatalf("the cache found %d and read %d, want 2 and 4", hits, misses)
	}
	for _, none := range []*Cache[int, int]{New[int, int](Options{}), nil} {
		_, _ = none.Load(ctx, 1, r.of(1))
		if hits, misses := none.Lookups(); hits != 0 || misses != 0 {
			t.Fatalf("a cache that keeps nothing counted %d and %d", hits, misses)
		}
	}
}

// The caches of a process are named for what they keep.
func TestTheCachesOfAProcessAreNamed(t *testing.T) {
	c := NewInvocations(10, time.Second, nil)
	var names []string
	for _, cache := range c.Lookups() {
		names = append(names, cache.Name)
		if hits, misses := cache.Read(); hits != 0 || misses != 0 {
			t.Fatalf("the cache %s counted %d and %d before any load", cache.Name, hits, misses)
		}
	}
	if got := strings.Join(names, ","); got != "function,alias,version,signature,egress" {
		t.Fatalf("the caches are %s", got)
	}
}
