//go:build unix

package worker

import (
	"sync"
	"testing"
	"time"
)

// size is how many processes the cache holds.
func (c *keptCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byAge.Len()
}

// first is the process put aside first for function, or nil.
func (c *keptCache) first(function string) *process {
	c.mu.Lock()
	defer c.mu.Unlock()
	own := c.byFunction[function]
	if own == nil {
		return nil
	}
	entry, _ := own.Front().Value.(*keptEntry)
	return entry.w
}

// fakeClock is a clock that moves only when told to. A pool reads it from
// its own goroutines while the test moves it.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// A function gets the process it put aside last; the one that waited longest
// of all makes room when the cache is full, whichever function it ran.
func TestTheKeptCacheHandsOutTheLastAndEvictsTheOldest(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0)}
	cache := newKeptCache(3, clock.Now)
	a1, a2, b1, c1 := &process{}, &process{}, &process{}, &process{}
	for _, put := range []struct {
		function string
		w        *process
	}{{"a", a1}, {"b", b1}, {"a", a2}} {
		if evicted, ok := cache.put(put.function, put.w); !ok || evicted != nil {
			t.Fatalf("put %s = %v %v with room left", put.function, evicted, ok)
		}
		clock.advance(time.Second)
	}
	if evicted, ok := cache.put("c", c1); !ok || evicted != a1 {
		t.Fatalf("a full cache made room with %p, want the oldest %p", evicted, a1)
	}
	if got := cache.take("a"); got != a2 {
		t.Fatalf("take a = %p, want the last put aside %p", got, a2)
	}
	if got := cache.take("a"); got != nil {
		t.Fatalf("take a again = %p, want none", got)
	}
	if got := cache.size(); got != 2 {
		t.Fatalf("size = %d, want 2", got)
	}

	// Retiring takes what waited since before the cutoff, and what is gone.
	retired := cache.retire(clock.Now().Add(-time.Second), func(w *process) bool { return w == c1 })
	if len(retired) != 2 || cache.size() != 0 || cache.take("b") != nil || cache.take("c") != nil {
		t.Fatalf("retired %v, %d left", retired, cache.size())
	}

	// A closed cache gives up what it holds and takes nothing more.
	if _, ok := cache.put("a", a1); !ok {
		t.Fatal("an open cache refused a process")
	}
	if all := cache.close(); len(all) != 1 || all[0] != a1 {
		t.Fatalf("close = %v", all)
	}
	if _, ok := cache.put("a", a2); ok || cache.size() != 0 {
		t.Fatal("a closed cache took a process")
	}
}
