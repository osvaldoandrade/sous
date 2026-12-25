package python

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// measure counts a directory as a tmpfs does: the bytes of its files, each
// rounded up to whole pages, and one entry for each file, directory and link,
// whatever a link points at.
func TestMeasureCountsWhatADirectoryHolds(t *testing.T) {
	page := int64(os.Getpagesize())
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "large"), make([]byte, 10*page), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, size := range map[string]int64{"empty": 0, "one-byte": 1, "a-page": page, "sub/more": page + 1, "sub/deeper/last": 3 * page} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Links out of the directory, to a directory and to a file, and one
	// that leads back to the directory itself.
	for name, target := range map[string]string{"to-a-directory": outside, "sub/to-a-file": filepath.Join(outside, "large"), "sub/around": dir} {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Skipf("this system makes no symbolic links: %v", err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	held, err := measure(root, everything())
	// Five files of 0, 1, 1, 2 and 3 pages, two directories, and three links
	// of a page each at the most.
	if err != nil || held.entries != 10 || held.bytes < 7*page || held.bytes > 10*page {
		t.Fatalf("measure = %+v, %v; want 10 entries and 7 to 10 pages of %d bytes", held, err, page)
	}

	// It stops as soon as it knows the directory holds more than it may.
	for name, most := range map[string]usage{
		"in bytes":   {bytes: page, entries: 100},
		"in entries": {bytes: 100 * page, entries: 3},
	} {
		part, err := measure(root, most)
		if err != nil || part.within(most) || part.entries >= held.entries {
			t.Errorf("measure with at most %+v %s = %+v, %v; want a count past it that stopped before the end, %+v", most, name, part, err, held)
		}
	}
}

// measure reads a directory with more entries than it may hold a batch at a
// time, and stops at the first batch that passes the count.
func TestMeasureStopsInADirectoryOfManyEntries(t *testing.T) {
	dir := t.TempDir()
	const files = 4 * measureBatch
	for i := range files {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%d", i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	most := usage{bytes: mib, entries: 10}
	if held, err := measure(root, most); err != nil || held.entries != most.entries+1 {
		t.Fatalf("measure of %d files that may be %d = %+v, %v; want it to stop at %d", files, most.entries, held, err, most.entries+1)
	}
	if held, err := measure(root, everything()); err != nil || held != (usage{entries: files}) {
		t.Fatalf("measure of %d empty files = %+v, %v", files, held, err)
	}
}

// A scratch directory that cannot be measured is not within its quota: one
// whose directories go deeper than measure goes, and one the runner cannot
// read.
func TestAScratchDirectoryThatCannotBeMeasuredIsNotWithinItsQuota(t *testing.T) {
	for name, spoil := range map[string]func(t *testing.T, dir string){
		"deeper than measure goes": func(t *testing.T, dir string) {
			if err := os.MkdirAll(filepath.Join(dir, strings.Repeat("d/", measureDepth)), 0o700); err != nil {
				t.Fatal(err)
			}
		},
		"a directory closed to its owner": func(t *testing.T, dir string) {
			if os.Geteuid() == 0 {
				t.Skip("root reads every directory")
			}
			closed := filepath.Join(dir, "closed")
			if err := os.Mkdir(closed, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(closed, 0o700) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := newSharedPlace(defaultScratch)
			if err != nil {
				t.Fatal(err)
			}
			defer p.remove()
			p.begin()
			if !p.withinQuota() {
				t.Fatal("an empty scratch directory is not within its quota")
			}
			spoil(t, p.dir)
			if p.withinQuota() {
				t.Fatal("a scratch directory that cannot be measured is within its quota")
			}
		})
	}
	// A place that never began has nothing to compare its directory with.
	p, err := newSharedPlace(defaultScratch)
	if err != nil {
		t.Fatal(err)
	}
	defer p.remove()
	if p.withinQuota() {
		t.Fatal("a scratch directory nobody measured at the start is within its quota")
	}
}
