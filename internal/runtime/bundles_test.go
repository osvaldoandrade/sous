package runtime

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// A bundle is known again by its very bytes: the same slice is the same
// bundle, however often it is given, and equal bytes elsewhere, or fewer of
// the same, are another.
func TestOpenBundlesKnowABundleByItsBytes(t *testing.T) {
	memo := NewOpenBundles(8, 1<<20)
	raw := []byte("the bytes of a bundle")
	first := memo.Open(raw)
	for name, again := range map[string][]byte{
		"the same slice":                raw,
		"a slice of all the same bytes": raw[:len(raw):len(raw)],
	} {
		if memo.Open(again) != first {
			t.Errorf("%s was opened as another bundle", name)
		}
	}
	others := map[string][]byte{
		"equal bytes elsewhere":        bytes.Clone(raw),
		"fewer of the same bytes":      raw[:len(raw)-1],
		"the same bytes but the first": raw[1:],
	}
	for name, other := range others {
		if memo.Open(other) == first {
			t.Errorf("%s were opened as the bundle", name)
		}
	}
	want := OpenBundlesStats{MaxBundles: 8, MaxBytes: 1 << 20, Bundles: 4, Bytes: int64(4*len(raw) - 2), Hits: 2, Opens: 4}
	if stats := memo.Stats(); stats != want {
		t.Fatalf("the memo has %+v, want %+v", stats, want)
	}
}

// reading and otherReading are what two runtimes read from a bundle.
type (
	reading      struct{ files int }
	otherReading struct{ manifest string }
)

// What a runtime reads from a bundle it reads once, however many invocations
// ask, and each runtime reads for itself.
func TestABundleIsReadOnceForEachRuntime(t *testing.T) {
	memo := NewOpenBundles(8, 1<<20)
	raw := []byte("the bytes of a bundle")
	var reads, otherReads int
	read := func(got []byte) (*reading, int64) {
		if &got[0] != &raw[0] || len(got) != len(raw) {
			t.Errorf("the reader was given other bytes than the bundle's")
		}
		reads++
		return &reading{files: 2}, 100
	}
	readOther := func([]byte) (otherReading, int64) {
		otherReads++
		return otherReading{manifest: "cs-js"}, 10
	}
	var first *reading
	for i := range 3 {
		got := ReadBundle(memo.Open(raw), read)
		if i == 0 {
			first = got
		}
		if got != first || got.files != 2 {
			t.Fatalf("invocation %d read %+v, not what the first read", i, got)
		}
		if other := ReadBundle(memo.Open(raw), readOther); other.manifest != "cs-js" {
			t.Fatalf("invocation %d of the other runtime read %+v", i, other)
		}
	}
	if reads != 1 || otherReads != 1 {
		t.Fatalf("three invocations read the bundle %d and %d times", reads, otherReads)
	}
	want := OpenBundlesStats{MaxBundles: 8, MaxBytes: 1 << 20, Bundles: 1, Bytes: int64(len(raw)) + 110, Hits: 5, Opens: 1, Reads: 2}
	if stats := memo.Stats(); stats != want {
		t.Fatalf("the memo has %+v, want %+v", stats, want)
	}
}

// The digest of a bundle, and that of each of its parts, is computed once.
func TestTheDigestsOfABundleAreComputedOnce(t *testing.T) {
	memo := NewOpenBundles(8, 1<<20)
	raw, part, other := []byte("the bytes of a bundle"), []byte("function.js"), []byte("lib.js")
	for range 3 {
		b := memo.Open(raw)
		if b.Sum() != sha256.Sum256(raw) {
			t.Fatal("the digest of the bundle is not that of its bytes")
		}
		if b.SumOf("function.js", part) != sha256.Sum256(part) || b.SumOf("deps/lib.js", other) != sha256.Sum256(other) {
			t.Fatal("the digest of a part is not that of its bytes")
		}
	}
	if stats := memo.Stats(); stats.Digests != 3 || stats.Reads != 0 {
		t.Fatalf("three invocations left %+v: the bundle and its two parts are hashed once each", stats)
	}
}

// keeps reports whether the memo still keeps b.
func (m *OpenBundles) keeps(b *OpenBundle) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return b.element != nil
}

// The memo keeps what fits in its bundles and its bytes, and lets go of what
// was used longest ago first. What a runtime read counts with the bundle.
func TestOpenBundlesKeepWhatWasUsedLast(t *testing.T) {
	type open struct {
		name string
		size int
		// read is how many bytes a runtime reads from the bundle, besides it.
		read int64
	}
	cases := []struct {
		name       string
		maxBundles int
		maxBytes   int64
		opens      []open
		// again is opened once more before the last of opens.
		again string
		kept  []string
		bytes int64
	}{
		{
			name: "everything fits", maxBundles: 4, maxBytes: 100,
			opens: []open{{"a", 20, 20}, {"b", 30, 30}},
			kept:  []string{"a", "b"}, bytes: 100,
		},
		{
			name: "the oldest goes when there are too many", maxBundles: 2, maxBytes: 1000,
			opens: []open{{"a", 10, 0}, {"b", 10, 0}, {"c", 10, 0}},
			kept:  []string{"b", "c"}, bytes: 20,
		},
		{
			name: "the oldest goes when they take too much", maxBundles: 8, maxBytes: 100,
			opens: []open{{"a", 20, 20}, {"b", 20, 20}, {"c", 20, 20}},
			kept:  []string{"b", "c"}, bytes: 80,
		},
		{
			name: "what was opened again stays", maxBundles: 2, maxBytes: 1000,
			opens: []open{{"a", 10, 0}, {"b", 10, 0}, {"c", 10, 0}}, again: "a",
			kept: []string{"a", "c"}, bytes: 20,
		},
		{
			name: "as many go as must", maxBundles: 8, maxBytes: 100,
			opens: []open{{"a", 10, 20}, {"b", 10, 20}, {"c", 10, 20}, {"d", 40, 50}},
			kept:  []string{"d"}, bytes: 90,
		},
		{
			name: "a bundle larger than everything is not kept", maxBundles: 8, maxBytes: 100,
			opens: []open{{"a", 40, 0}, {"big", 101, 0}},
			kept:  []string{"a"}, bytes: 40,
		},
		{
			name: "a bundle that is too large once it is read is let go of", maxBundles: 8, maxBytes: 100,
			opens: []open{{"a", 40, 0}, {"big", 60, 60}},
		},
		{
			name: "a memo of no bundles keeps nothing", maxBundles: 0, maxBytes: 100,
			opens: []open{{"a", 10, 0}},
		},
		{
			name: "a memo of no bytes keeps nothing", maxBundles: 8, maxBytes: 0,
			opens: []open{{"a", 10, 0}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			memo := NewOpenBundles(tc.maxBundles, tc.maxBytes)
			raws, entries := map[string][]byte{}, map[string]*OpenBundle{}
			for i, o := range tc.opens {
				if tc.again != "" && i == len(tc.opens)-1 {
					if memo.Open(raws[tc.again]) != entries[tc.again] {
						t.Fatalf("%s was not open any more", tc.again)
					}
				}
				raws[o.name] = make([]byte, o.size)
				entries[o.name] = memo.Open(raws[o.name])
				if got := ReadBundle(entries[o.name], func([]byte) (string, int64) { return o.name, o.read }); got != o.name {
					t.Fatalf("%s read %q", o.name, got)
				}
			}
			var kept []string
			for _, o := range tc.opens {
				if memo.keeps(entries[o.name]) {
					kept = append(kept, o.name)
				}
			}
			if !slices.Equal(kept, tc.kept) {
				t.Fatalf("kept %v, want %v", kept, tc.kept)
			}
			if stats := memo.Stats(); stats.Bundles != len(tc.kept) || stats.Bytes != tc.bytes {
				t.Fatalf("the memo keeps %d bundles of %d bytes, want %d of %d", stats.Bundles, stats.Bytes, len(tc.kept), tc.bytes)
			}
			// What is kept is found again, and what is not is opened anew.
			for _, name := range tc.kept {
				if memo.Open(raws[name]) != entries[name] {
					t.Fatalf("%s, which is kept, was opened anew", name)
				}
			}
			for _, o := range tc.opens {
				if !slices.Contains(tc.kept, o.name) && memo.Open(raws[o.name]) == entries[o.name] {
					t.Fatalf("%s, which was let go of, was found open", o.name)
				}
			}
		})
	}
}

// What the memo keeps is what the bundles and their readings take, as the
// entries come and go.
func TestOpenBundlesCountTheBytesTheyKeep(t *testing.T) {
	memo := NewOpenBundles(2, 1000)
	a, b, c := make([]byte, 100), make([]byte, 200), make([]byte, 300)
	read := func(size int64) func([]byte) (int, int64) {
		return func([]byte) (int, int64) { return 0, size }
	}
	ReadBundle(memo.Open(a), read(10))
	ReadBundle(memo.Open(b), read(20))
	if stats := memo.Stats(); stats.Bundles != 2 || stats.Bytes != 330 {
		t.Fatalf("two bundles and their readings take %+v", stats)
	}
	// The third takes the place of the first, with what was read from it.
	ReadBundle(memo.Open(c), read(30))
	if stats := memo.Stats(); stats.Bundles != 2 || stats.Bytes != 550 {
		t.Fatalf("after the first was let go of the memo keeps %+v", stats)
	}
	// A reading of no size, or of less, takes nothing away.
	ReadBundle(memo.Open(c), func([]byte) (string, int64) { return "", -50 })
	if stats := memo.Stats(); stats.Bytes != 550 {
		t.Fatalf("a reading of negative size left %+v", stats)
	}
}

// An invocation holds the bundle it opened until it ends: what the memo let
// go of meanwhile is still read once for it, and counts for nothing in the
// memo.
func TestAnInvocationKeepsTheBundleTheMemoLetGoOf(t *testing.T) {
	memo := NewOpenBundles(1, 1000)
	first, second := []byte("first bundle"), []byte("second bundle")
	held := memo.Open(first)
	memo.Open(second) // takes the place of the first
	reads := 0
	read := func(raw []byte) (string, int64) {
		reads++
		return string(raw), 500
	}
	for range 2 {
		if got := ReadBundle(held, read); got != "first bundle" {
			t.Fatalf("the bundle let go of read %q", got)
		}
	}
	if held.Sum() != sha256.Sum256(first) {
		t.Fatal("the bundle let go of has another digest")
	}
	want := OpenBundlesStats{MaxBundles: 1, MaxBytes: 1000, Bundles: 1, Bytes: int64(len(second)), Opens: 2, Reads: 1, Digests: 1}
	if stats := memo.Stats(); reads != 1 || stats != want {
		t.Fatalf("read %d times, and the memo has %+v, want %+v", reads, stats, want)
	}
	if memo.Open(first) == held {
		t.Fatal("the bundle let go of was still open")
	}
}

// A runner without a memo reads every bundle, and counts nothing.
func TestANilOpenBundlesKeepsNothing(t *testing.T) {
	var memo *OpenBundles
	raw := []byte("the bytes of a bundle")
	reads := 0
	for range 2 {
		b := memo.Open(raw)
		ReadBundle(b, func([]byte) (int, int64) { reads++; return reads, 10 })
		if b.Sum() != sha256.Sum256(raw) || b.SumOf("part", raw[:3]) != sha256.Sum256(raw[:3]) {
			t.Fatal("a bundle no memo keeps has other digests")
		}
	}
	if reads != 2 || memo.Stats() != (OpenBundlesStats{}) {
		t.Fatalf("read %d times, stats %+v", reads, memo.Stats())
	}
}

// A reader that panics fails every invocation of the bundle alike, and is not
// run again.
func TestAReaderThatPanicsFailsEveryInvocationAlike(t *testing.T) {
	memo := NewOpenBundles(8, 1<<20)
	raw := []byte("the bytes of a bundle")
	reads := 0
	read := func([]byte) (int, int64) {
		reads++
		panic("the reader broke")
	}
	for i := range 2 {
		func() {
			defer func() {
				if rec := recover(); rec != "the reader broke" {
					t.Errorf("invocation %d recovered %v", i, rec)
				}
			}()
			ReadBundle(memo.Open(raw), read)
		}()
	}
	if reads != 1 {
		t.Fatalf("the reader ran %d times", reads)
	}
}

// Invocations that come at once open a bundle once and read it once, and the
// memo stays within its bounds while bundles come and go.
func TestOpenBundlesAreSafeForConcurrentUse(t *testing.T) {
	const bundles, size, readSize = 6, 64, 64
	// Room for four of the six, each with its reading.
	memo := NewOpenBundles(4, 4*(size+readSize))
	raws := make([][]byte, bundles)
	reads := make([]atomic.Int64, bundles)
	for i := range raws {
		raws[i] = bytes.Repeat([]byte{byte(i)}, size)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 300 {
				n := (g + i) % bundles
				b := memo.Open(raws[n])
				got := ReadBundle(b, func(raw []byte) (byte, int64) {
					reads[n].Add(1)
					return raw[0], readSize
				})
				if got != byte(n) || b.Sum() != sha256.Sum256(raws[n]) || b.SumOf("first", raws[n][:1]) != sha256.Sum256(raws[n][:1]) {
					t.Errorf("bundle %d read %d", n, got)
					return
				}
				if stats := memo.Stats(); stats.Bundles > 4 || stats.Bytes > 4*(size+readSize) {
					t.Errorf("the memo keeps %+v, past its bounds", stats)
					return
				}
			}
		})
	}
	wg.Wait()
	stats := memo.Stats()
	var total uint64
	for i := range reads {
		total += uint64(reads[i].Load())
	}
	// Every entry was read once, and no bundle is open twice at a time.
	if stats.Hits+stats.Opens != 8*300 || stats.Reads != total || stats.Reads != stats.Opens || stats.Digests != 2*stats.Opens {
		t.Fatalf("the memo has %+v after %d reads", stats, total)
	}

	// One bundle, opened by all at once, is read once.
	one := NewOpenBundles(4, 1<<20)
	raw := bytes.Repeat([]byte{7}, size)
	var onceReads atomic.Int64
	for range 8 {
		wg.Go(func() {
			for range 50 {
				ReadBundle(one.Open(raw), func([]byte) (int, int64) {
					onceReads.Add(1)
					time.Sleep(time.Millisecond)
					return 0, readSize
				})
			}
		})
	}
	wg.Wait()
	if stats := one.Stats(); onceReads.Load() != 1 || stats.Opens != 1 || stats.Reads != 1 || stats.Hits != 8*50-1 {
		t.Fatalf("a bundle opened by eight at once was read %d times: %+v", onceReads.Load(), stats)
	}
}

// What is wrong with a bundle fails its invocations before any code runs, as
// a manifest that cannot be validated does.
func TestTheOutcomeOfABundleFailure(t *testing.T) {
	start := time.Now().Add(-5 * time.Millisecond)
	out := (&BundleFailure{Type: "ManifestError", Message: "unsupported schema"}).Outcome(start)
	if out.Status != "error" || out.Error == nil || out.Error.Type != "ManifestError" || out.Error.Message != "unsupported schema" ||
		out.ResolvedCode != cserrors.CSValidationManifest || out.DurationMS < 5 {
		t.Fatalf("the outcome is %+v %+v", out, out.Error)
	}
	if out.Result != nil {
		t.Fatalf("a bundle that failed answered %+v", out.Result)
	}
}
