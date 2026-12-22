package runtime

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

// A cache counts the lookups that found code and those that did not.
func TestTheCodeCacheCountsHitsAndMisses(t *testing.T) {
	cache := NewCodeCache(100)
	cache.Get("a")
	cache.Put("a", "code", 10, nil)
	cache.Get("a")
	cache.Get("a")
	if stats := cache.Stats(); stats != (CodeCacheStats{MaxBytes: 100, Entries: 1, Bytes: 10, Hits: 2, Misses: 1}) {
		t.Fatalf("the cache has %+v", stats)
	}
}

// A cache keeps what fits in its bytes, lets go of what was used longest
// ago first, and releases what it lets go of, once.
func TestTheCodeCacheKeepsWhatWasUsedLast(t *testing.T) {
	type put struct {
		key  string
		size int64
	}
	cases := []struct {
		name     string
		maxBytes int64
		puts     []put
		// get is read after the puts but the last.
		get      string
		kept     []string
		released []string
		bytes    int64
	}{
		{
			name: "everything fits", maxBytes: 100,
			puts: []put{{"a", 40}, {"b", 60}},
			kept: []string{"a", "b"}, bytes: 100,
		},
		{
			name: "the oldest goes first", maxBytes: 100,
			puts: []put{{"a", 40}, {"b", 40}, {"c", 40}},
			kept: []string{"b", "c"}, released: []string{"a"}, bytes: 80,
		},
		{
			name: "what was read stays", maxBytes: 100,
			puts: []put{{"a", 40}, {"b", 40}, {"c", 40}}, get: "a",
			kept: []string{"a", "c"}, released: []string{"b"}, bytes: 80,
		},
		{
			name: "as many go as must", maxBytes: 100,
			puts: []put{{"a", 30}, {"b", 30}, {"c", 30}, {"d", 90}},
			kept: []string{"d"}, released: []string{"a", "b", "c"}, bytes: 90,
		},
		{
			name: "what is larger than the cache is not kept", maxBytes: 100,
			puts: []put{{"a", 40}, {"big", 101}},
			kept: []string{"a"}, released: []string{"big"}, bytes: 40,
		},
		{
			name: "a cache of no bytes keeps nothing", maxBytes: 0,
			puts:     []put{{"a", 0}, {"b", 10}},
			released: []string{"a", "b"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewCodeCache(tc.maxBytes)
			var released []string
			for i, p := range tc.puts {
				if tc.get != "" && i == len(tc.puts)-1 {
					if _, ok := cache.Get(tc.get); !ok {
						t.Fatalf("%s was not there to read", tc.get)
					}
				}
				cache.Put(p.key, "code of "+p.key, p.size, func() { released = append(released, p.key) })
			}
			var kept []string
			for _, p := range tc.puts {
				if value, ok := cache.Get(p.key); ok {
					if value != "code of "+p.key {
						t.Fatalf("%s holds %v", p.key, value)
					}
					kept = append(kept, p.key)
				}
			}
			if !slices.Equal(kept, tc.kept) || !slices.Equal(released, tc.released) {
				t.Fatalf("kept %v and released %v, want %v and %v", kept, released, tc.kept, tc.released)
			}
			if stats := cache.Stats(); stats.Entries != len(tc.kept) || stats.Bytes != tc.bytes {
				t.Fatalf("the cache holds %d entries of %d bytes, want %d of %d", stats.Entries, stats.Bytes, len(tc.kept), tc.bytes)
			}
		})
	}
}

// Of two invocations that compiled the same code at once, the code of the
// first stays, since invocations may be running it, and the second is
// released.
func TestTheCodeCacheKeepsTheFirstOfTheSameCode(t *testing.T) {
	cache := NewCodeCache(100)
	var released []string
	if !cache.Put("k", "first", 10, func() { released = append(released, "first") }) {
		t.Fatal("the first was not kept")
	}
	if cache.Put("k", "second", 10, func() { released = append(released, "second") }) {
		t.Fatal("the second replaced the first")
	}
	if value, _ := cache.Get("k"); value != "first" || !slices.Equal(released, []string{"second"}) || cache.Stats().Bytes != 10 {
		t.Fatalf("the cache holds %v, %+v, and released %v", value, cache.Stats(), released)
	}
}

func TestTheCodeCacheIsSafeForConcurrentUse(t *testing.T) {
	cache := NewCodeCache(64)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				key := fmt.Sprint((g + i) % 16)
				if _, ok := cache.Get(key); !ok {
					cache.Put(key, key, 8, nil)
				}
			}
		})
	}
	wg.Wait()
	if stats := cache.Stats(); stats.Bytes > 64 || stats.Bytes != int64(stats.Entries)*8 || stats.Hits+stats.Misses != 8*200 {
		t.Fatalf("the cache has %+v", stats)
	}
}
