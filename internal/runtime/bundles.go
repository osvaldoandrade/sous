package runtime

import (
	"container/list"
	"crypto/sha256"
	"sync"
	"sync/atomic"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The bounds of the OpenBundles of a Wiring that names none: how many bundles
// it keeps open, and how much memory they may take with what was read from
// them. A bundle of 16 MiB, the largest a version has by default, takes twice
// that open.
const (
	DefaultOpenBundles     = 64
	DefaultOpenBundleBytes = 64 << 20
)

// OpenBundles keeps open the bundles the runtimes were given: what a runtime
// read from the bytes of a bundle stays for the invocations that follow, so
// that a bundle is unpacked, its manifest parsed and its code hashed once,
// and not at every invocation.
//
// A bundle is known again by its bytes themselves, by where they lie in
// memory and how many they are, and not by what they hold: to compare or to
// hash them is the work this saves. That rests on one rule, which every
// caller of an Executor keeps:
//
//	The bytes of a bundle given to Execute are never changed afterwards.
//
// The invoker gives every invocation of a version the bytes it keeps under
// their digest, and a function's process the bytes it was sent. An entry
// holds the bytes it is for, so that their memory serves nothing else while
// the entry lives, and the same place and length cannot come to name other
// bytes. That holds for memory the collector manages, as that of every
// bundle is; bytes that lie elsewhere must stay where they are, unchanged,
// for as long as the program runs. Equal bytes in another place are another
// bundle here: they are read again, as every bundle was at every invocation
// before.
//
// What an entry holds was read from the bytes alone, such as the files, the
// manifest and the digests, and is not changed once it is read: invocations
// share it as they share compiled code, and nothing of an invocation is in
// it. Compiled code is not in it either: a runtime finds that in its
// CodeCache, by the digest it finds here.
//
// It keeps up to a number of bundles and of bytes; past either, the entry
// used longest ago goes first. An invocation holds the entry it took until it
// ends, whatever was let go of meanwhile.
//
// A program builds one and gives it to its runtimes (Wiring.Bundles). It is
// safe for concurrent use.
type OpenBundles struct {
	maxBundles int
	maxBytes   int64

	mu    sync.Mutex
	bytes int64
	// order has the entries, the one used last first.
	order   list.List
	entries map[bundleID]*list.Element
	// hits and opens count the lookups (see OpenBundlesStats).
	hits, opens uint64

	// reads and digests count what was read and hashed.
	reads, digests atomic.Uint64
}

// bundleID names the bytes of a bundle by where they lie: their first byte
// and how many they are.
type bundleID struct {
	first *byte
	size  int
}

// NewOpenBundles returns an OpenBundles that keeps up to maxBundles bundles
// open, which take up to maxBytes of memory with what was read from them.
// Zero or less of either keeps nothing, so that every invocation reads its
// bundle.
func NewOpenBundles(maxBundles int, maxBytes int64) *OpenBundles {
	return &OpenBundles{maxBundles: maxBundles, maxBytes: maxBytes}
}

// Open returns the bundle of raw open: the entry kept for these very bytes,
// or a new one, which is kept when it fits. The caller must not change raw
// from here on.
func (m *OpenBundles) Open(raw []byte) *OpenBundle {
	b := &OpenBundle{raw: raw, memo: m}
	if m == nil {
		return b
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(raw) == 0 || m.maxBundles <= 0 || int64(len(raw)) > m.maxBytes {
		// Nothing names an empty bundle, and one larger than everything
		// that may be kept is read by each invocation, as before.
		m.opens++
		return b
	}
	id := bundleID{first: &raw[0], size: len(raw)}
	if element, ok := m.entries[id]; ok {
		m.hits++
		m.order.MoveToFront(element)
		return element.Value.(*OpenBundle)
	}
	m.opens++
	if m.entries == nil {
		m.entries = map[bundleID]*list.Element{}
	}
	b.bytes = int64(len(raw))
	b.element = m.order.PushFront(b)
	m.entries[id] = b.element
	m.bytes += b.bytes
	m.trim()
	return b
}

// trim lets go of the entries used longest ago until what is kept is within
// the bounds. The caller holds the lock.
func (m *OpenBundles) trim() {
	for m.order.Len() > 0 && (m.order.Len() > m.maxBundles || m.bytes > m.maxBytes) {
		gone := m.order.Remove(m.order.Back()).(*OpenBundle)
		delete(m.entries, bundleID{first: &gone.raw[0], size: len(gone.raw)})
		m.bytes -= gone.bytes
		gone.element = nil
	}
}

// read counts a reading of b, which takes size bytes more than b did.
func (m *OpenBundles) read(b *OpenBundle, size int64) {
	if m == nil {
		return
	}
	m.reads.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if b.element == nil {
		return // not kept, or let go of since
	}
	size = max(size, 0)
	b.bytes += size
	m.bytes += size
	m.trim()
}

// digested counts a digest computed.
func (m *OpenBundles) digested() {
	if m != nil {
		m.digests.Add(1)
	}
}

// OpenBundlesStats says what an OpenBundles keeps and what was done for it.
type OpenBundlesStats struct {
	// MaxBundles and MaxBytes are its bounds.
	MaxBundles int
	MaxBytes   int64
	// Bundles is how many bundles are kept open, and Bytes about how much
	// memory they take with what was read from them.
	Bundles int
	Bytes   int64
	// Hits and Opens count the lookups that found the bundle open and those
	// that opened it.
	Hits, Opens uint64
	// Reads counts the times a runtime read a bundle, which is when it is
	// unpacked and its manifest parsed, and Digests the digests computed of
	// bundles and of their files.
	Reads, Digests uint64
}

// Stats returns what is kept open and what was done for it.
func (m *OpenBundles) Stats() OpenBundlesStats {
	if m == nil {
		return OpenBundlesStats{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return OpenBundlesStats{
		MaxBundles: m.maxBundles, MaxBytes: m.maxBytes, Bundles: len(m.entries), Bytes: m.bytes,
		Hits: m.hits, Opens: m.opens, Reads: m.reads.Load(), Digests: m.digests.Load(),
	}
}

// OpenBundle is a bundle a runtime was given, and what the runtimes read from
// its bytes. Each thing is read once, by the first invocation that needs it,
// and never changed afterwards: the invocations of the bundle share it.
type OpenBundle struct {
	raw  []byte
	memo *OpenBundles

	mu sync.Mutex
	// readings holds what each runtime read from the bytes, by the type of
	// its reading (ReadBundle).
	readings map[any]any
	// sum is the digest of the bundle and sums those of its parts by name,
	// each once it was asked for.
	sum  *[sha256.Size]byte
	sums map[string][sha256.Size]byte

	// element is the place of the entry in memo, nil when memo does not keep
	// it, and bytes what the entry takes: the bundle and what was read from
	// it. Both are guarded by the lock of memo.
	element *list.Element
	bytes   int64
}

// readingOf is the place of the reading of type T among those of a bundle.
type readingOf[T any] struct{}

// ReadBundle returns what read made of the bytes of b the first time a
// reading of type T was asked for. Each runtime has a type of its own for
// what it reads from a bundle, and so reads a bundle once for as long as it
// stays open; invocations that come at once wait for the one that reads.
// size is about how much memory the reading takes besides the bundle. The
// reading must hold nothing of an invocation, and nobody may change it.
func ReadBundle[T any](b *OpenBundle, read func(raw []byte) (reading T, size int64)) T {
	b.mu.Lock()
	once, ok := b.readings[readingOf[T]{}].(func() T)
	if !ok {
		once = sync.OnceValue(func() T {
			reading, size := read(b.raw)
			b.memo.read(b, size)
			return reading
		})
		if b.readings == nil {
			b.readings = map[any]any{}
		}
		b.readings[readingOf[T]{}] = once
	}
	b.mu.Unlock()
	return once()
}

// Sum returns the SHA-256 of the bundle, computed the first time it is asked
// for.
func (b *OpenBundle) Sum() [sha256.Size]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sum == nil {
		sum := sha256.Sum256(b.raw)
		b.sum = &sum
		b.memo.digested()
	}
	return *b.sum
}

// SumOf returns the SHA-256 of part, computed the first time it is asked for
// under name. name names part among what was read from the bundle, as the
// path of a file does: the same name always comes with the same bytes.
func (b *OpenBundle) SumOf(name string, part []byte) [sha256.Size]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	sum, ok := b.sums[name]
	if !ok {
		sum = sha256.Sum256(part)
		if b.sums == nil {
			b.sums = map[string][sha256.Size]byte{}
		}
		b.sums[name] = sum
		b.memo.digested()
	}
	return sum
}

// BundleFailure is why the function of a bundle cannot run: what a runtime
// that read the bundle found wrong with it, which every invocation of the
// bundle fails with before any code runs.
type BundleFailure struct {
	// Type is the type of the error, such as BundleError or ManifestError,
	// and Message what it says.
	Type, Message string
}

// Outcome is the outcome of an invocation of the bundle that began at start.
func (f *BundleFailure) Outcome(start time.Time) ExecutionOutput {
	return Failed(f.Type, f.Message, cserrors.CSValidationManifest, start)
}
