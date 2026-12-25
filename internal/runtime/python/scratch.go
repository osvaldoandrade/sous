package python

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
)

// The scratch directory of an interpreter holds the files it starts with (the
// bundle, the audit bootstrap, the runtime and the module cs) and what its
// function writes there: it is the interpreter's working directory and its
// /tmp. What the function writes is held to a quota (Wiring.PythonScratchMB),
// so that a function does not fill the invoker, at once or a little with
// every invocation of an interpreter that is kept.
//
// In namespaces of its own the scratch directory is a tmpfs of the sandbox,
// as large as the files it starts with and the quota: the system refuses the
// write that would pass it, for the whole life of the interpreter
// (mountScratch). An interpreter that runs as the user of the server writes
// to a directory of the host, which nothing holds to a size while it runs:
// the runner measures it after each answer, and does not keep an interpreter
// whose directory passed the quota (sharedPlace.withinQuota).

// usage is what a scratch directory holds, counted as a tmpfs counts it: the
// bytes of its files, each rounded up to whole pages of memory, and its
// entries, which are its files, its directories and its links.
type usage struct{ bytes, entries int64 }

// everything is more than any directory holds: measure counts the whole of a
// directory against it.
func everything() usage {
	return usage{bytes: math.MaxInt64, entries: math.MaxInt64}
}

// bytesPerEntry is how many bytes of its quota a scratch directory has for
// each entry it may hold: one file or directory for every 16 KiB, which is
// what a file system made for general use sets aside. The entries of a tmpfs
// are memory besides the bytes of its files, about a kilobyte each.
const bytesPerEntry = 16 << 10

// quotaOf is the quota of a scratch directory that may hold bytes besides the
// files it starts with.
func quotaOf(bytes int64) usage {
	return usage{bytes: bytes, entries: bytes / bytesPerEntry}
}

// plus is u and v together.
func (u usage) plus(v usage) usage {
	return usage{bytes: sum(u.bytes, v.bytes), entries: sum(u.entries, v.entries)}
}

// within reports whether u is no more than most, in bytes and in entries.
func (u usage) within(most usage) bool {
	return u.bytes <= most.bytes && u.entries <= most.entries
}

// sum is a and b, neither negative, together, or the largest number when
// that is less.
func sum(a, b int64) int64 {
	if b > math.MaxInt64-a {
		return math.MaxInt64
	}
	return a + b
}

// count adds to u the entry info describes: a file, with its bytes, a
// directory or a link.
func (u *usage) count(info fs.FileInfo) {
	u.entries++
	if !info.IsDir() {
		u.bytes = sum(u.bytes, wholePages(info.Size()))
	}
}

// wholePages is size bytes rounded up to whole pages of memory.
func wholePages(size int64) int64 {
	page := int64(os.Getpagesize())
	if rest := size % page; rest != 0 {
		return sum(size, page-rest)
	}
	return size
}

const (
	// measureBatch is how many entries of a directory measure reads at a
	// time, so that a directory with many does not take the memory of the
	// runner before the count stops it.
	measureBatch = 256
	// measureDepth is how many directories deep measure goes: it holds each
	// one open on its way down. A scratch directory that goes deeper is not
	// measured.
	measureDepth = 64
)

// errTooDeep is a scratch directory whose directories go deeper than
// measureDepth.
var errTooDeep = errors.New("the scratch directory goes too deep to be measured")

// measure adds up what the directory dir holds, and stops as soon as that is
// more than most: what it returns is then not within most, and not all of it.
//
// The directory is a function's, which may have put anything in it. A
// symbolic link counts as an entry and is not followed, wherever it points,
// and nothing is opened but directories, through dir, which keeps every step
// inside it.
func measure(dir *os.Root, most usage) (usage, error) {
	var held usage
	err := held.add(dir, most, measureDepth)
	return held, err
}

// add adds what dir holds to u, depth directories deep at the most, until u
// is more than most.
func (u *usage) add(dir *os.Root, most usage, depth int) error {
	if depth == 0 {
		return errTooDeep
	}
	list, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = list.Close() }()
	for {
		entries, err := list.ReadDir(measureBatch)
		for _, entry := range entries {
			if err := u.addEntry(dir, entry.Name(), most, depth); err != nil || !u.within(most) {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// addEntry adds the entry name of dir to u, with what it holds when it is a
// directory.
func (u *usage) addEntry(dir *os.Root, name string, most usage, depth int) error {
	info, err := dir.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		// Removed since it was listed: a thread of the function may still run.
		return nil
	}
	if err != nil {
		return err
	}
	u.count(info)
	if !info.IsDir() || !u.within(most) {
		return nil
	}
	sub, err := dir.OpenRoot(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = sub.Close() }()
	return u.add(sub, most, depth-1)
}
