package python

import (
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// errno is how the answer of writer names the error e.
func errno(e syscall.Errno) string { return fmt.Sprintf("errno %d", int(e)) }

// bundleWith is the bundle of a cs-python function whose code is src, with
// the files of extra besides.
func bundleWith(t *testing.T, src string, extra map[string][]byte) []byte {
	t.Helper()
	manifest, err := json.Marshal(defaultManifest())
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{"manifest.json": manifest, entryFile: []byte(src)}
	maps.Copy(files, extra)
	b, _, _, err := bundle.BuildCanonical(files)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The scratch directory of an interpreter in namespaces of its own has room
// for the quota of its runner, to the byte and to the entry, besides the
// files it started with, and it is the interpreter's own. A write within the
// quota works; the one that would pass it fails in the function with ENOSPC,
// which the function may handle.
func TestAnIsolatedInterpreterWritesNoMoreThanTheQuotaOfItsScratch(t *testing.T) {
	requireIsolation(t)
	code := buildPyBundle(t, defaultManifest(), writer)
	for name, tc := range map[string]struct {
		megabytes   int
		event       map[string]any
		free, wrote int64
	}{
		"megabytes of a quota of 4":     {4, map[string]any{"files": 6, "bytes": mib}, 4 * mib, 4},
		"megabytes of the default":      {0, map[string]any{"files": 70, "bytes": mib}, defaultScratch, 64},
		"empty files of a quota of 1":   {1, map[string]any{"files": 70}, mib, mib / bytesPerEntry},
		"a file as large as the quota":  {2, map[string]any{"files": 2, "bytes": 2 * mib}, 2 * mib, 1},
		"small files that fill a quota": {1, map[string]any{"files": 20, "bytes": mib / 16}, mib, 16},
	} {
		t.Run(name, func(t *testing.T) {
			got := write(t, scratchRunner(t, tc.megabytes, true, false), code, 1, tc.event)
			if got.Free != tc.free || got.Entries != tc.free/bytesPerEntry {
				t.Errorf("the scratch directory has room for %d bytes and %d entries, want %d and %d", got.Free, got.Entries, tc.free, tc.free/bytesPerEntry)
			}
			if int64(got.Wrote) != tc.wrote || got.stopped() != errno(syscall.ENOSPC) {
				t.Errorf("the function wrote %d files and was stopped by %s, want %d and %s", got.Wrote, got.stopped(), tc.wrote, errno(syscall.ENOSPC))
			}
			if got.Dir != sandboxWork || got.Owner != sandboxID || got.Mode != 0o700 {
				t.Errorf("the scratch directory is %s, of user %d, with mode %o", got.Dir, got.Owner, got.Mode)
			}
		})
	}
}

// A function that does not handle the write its quota refused fails as with
// any other exception of its own: the outcome is the function's error.
func TestAWritePastTheQuotaIsTheFunctionsOwnFailure(t *testing.T) {
	requireIsolation(t)
	req := defaultInvocation(20 * time.Second)
	req.Event = map[string]any{"files": 3, "bytes": mib, "careless": true}
	out := scratchRunner(t, 2, true, false).Execute(t.Context(), buildPyBundle(t, defaultManifest(), writer), req)
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeException || out.Result != nil {
		t.Fatalf("outcome = %s %+v %+v, want the exception of the function", out.Status, out.Error, out.Result)
	}
	if !strings.Contains(out.Error.Message, "OSError: [Errno 28]") {
		t.Fatalf("the function failed with %q, want the OSError of a full scratch directory", out.Error.Message)
	}
}

// A kept interpreter keeps its scratch directory, and its quota, for its
// whole life: one that writes a megabyte with every invocation reaches the
// quota, and the next write fails in the function, which is still served by
// the same interpreter.
func TestAKeptIsolatedInterpreterReachesItsQuotaOverItsLife(t *testing.T) {
	requireIsolation(t)
	r := scratchRunner(t, 4, true, true)
	code := buildPyBundle(t, defaultManifest(), writer)
	for n := 1; n <= 6; n++ {
		got := write(t, r, code, n, map[string]any{"files": 1, "bytes": mib})
		wrote, stopped, free := 1, "nothing", int64(4-(n-1))*mib
		if n > 4 {
			wrote, stopped, free = 0, errno(syscall.ENOSPC), 0
		}
		if got.Runs != n || got.Wrote != wrote || got.stopped() != stopped || got.Free != free {
			t.Fatalf("invocation %d = %+v, stopped by %s; want run %d of one interpreter, %d file written, stopped by %s, with %d bytes free before", n, got, got.stopped(), n, wrote, stopped, free)
		}
	}
}

// The working directory of an isolated interpreter and its /tmp are one
// directory with one quota: what is written under one name is there under the
// other, and counts against the same room.
func TestTheWorkingDirectoryAndTmpShareOneQuota(t *testing.T) {
	requireIsolation(t)
	r := scratchRunner(t, 4, true, true)
	code := buildPyBundle(t, defaultManifest(), writer)
	if got := write(t, r, code, 1, map[string]any{"dir": sandboxWork, "files": 3, "bytes": mib}); got.Wrote != 3 || got.stopped() != "nothing" {
		t.Fatalf("writing 3 MB of 4 to %s = %+v, stopped by %s", sandboxWork, got, got.stopped())
	}
	got := write(t, r, code, 2, map[string]any{"dir": "/tmp", "files": 3, "bytes": mib})
	if got.Runs != 2 || got.Free != mib || got.Wrote != 1 || got.stopped() != errno(syscall.ENOSPC) {
		t.Fatalf("writing 3 MB more to /tmp = %+v, stopped by %s; want room for 1 MB and one file written", got, got.stopped())
	}
	if !slices.Contains(got.Names, "f-1-0") || !slices.Contains(got.Names, entryFile) {
		t.Fatalf("/tmp holds %v, without what was written to %s", got.Names, sandboxWork)
	}
}

// A bundle larger than the quota runs: the quota is for what the function
// writes, besides the files it starts with.
func TestABundleLargerThanTheQuotaOfTheScratchRuns(t *testing.T) {
	requireIsolation(t)
	// Files of 3 MB and of a few bytes, in directories of their own, one of
	// them a hundred directories down, with a quota of 1 MB.
	down := strings.Repeat("deep/", 100) + "down.txt"
	code := bundleWith(t, writer, map[string][]byte{
		"data/blob.bin":       make([]byte, 3*mib),
		"data/more/small.txt": []byte("small"),
		"vendor/lib.py":       []byte("VALUE = 1\n"),
		down:                  []byte("down"),
	})
	got := write(t, scratchRunner(t, 1, true, false), code, 1, map[string]any{"blob": "data/blob.bin", "files": 3, "bytes": mib / 2})
	if got.Blob != 3*mib || got.Free != mib || got.Entries != mib/bytesPerEntry {
		t.Fatalf("with a bundle of 3 MB the function finds %d bytes of it, and room for %d bytes and %d entries; want %d, %d and %d", got.Blob, got.Free, got.Entries, 3*mib, mib, mib/bytesPerEntry)
	}
	if got.Wrote != 2 || got.stopped() != errno(syscall.ENOSPC) {
		t.Fatalf("the function wrote %d files of half a megabyte and was stopped by %s", got.Wrote, got.stopped())
	}
}

// Nothing in the scratch directory of an isolated interpreter can be run as a
// program or mapped to be run, under either of its names, while the same
// file runs in the scratch directory of an interpreter that runs as the user
// of the tests.
func TestNothingInTheScratchOfAnIsolatedInterpreterCanBeRun(t *testing.T) {
	requireIsolation(t)
	const tries = `
import mmap, os, sys
for d in sys.argv[1:]:
    path = os.path.join(d, "program-in-" + os.path.basename(d))
    with open(path, "w") as f:
        f.write("#!/bin/sh\necho ran\n")
    os.chmod(path, 0o700)
    with open(path, "rb") as f:
        try:
            mmap.mmap(f.fileno(), 0, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ | mmap.PROT_EXEC).close()
            print(d, "mapped")
        except OSError as e:
            print(d, "not mapped: errno %d" % e.errno)
    sys.stdout.flush()
    try:
        os.execv(path, [path])
    except OSError as e:
        print(d, "not run: errno %d" % e.errno)
`
	for _, isolate := range []bool{false, true} {
		where, err := openPlace(isolate, defaultScratch)
		if err != nil {
			t.Fatal(err)
		}
		dirs := []string{where.workDir()}
		want := where.workDir() + " mapped\nran\n"
		if isolate {
			dirs = []string{sandboxWork, "/tmp"}
			want = ""
			for _, dir := range dirs {
				want += dir + " not mapped: " + errno(syscall.EPERM) + "\n" + dir + " not run: " + errno(syscall.EACCES) + "\n"
			}
		}
		cmd := exec.CommandContext(t.Context(), "python3", append([]string{"-I", "-S", "-c", tries}, dirs...)...)
		cmd.Dir, cmd.Env = where.workDir(), childEnv(where.workDir())
		var said strings.Builder
		cmd.Stdout, cmd.Stderr = &said, &said
		err = where.run(cmd, nil)
		where.remove()
		if err != nil || said.String() != want {
			t.Errorf("isolated %v: %v, and the interpreter says:\n%swant:\n%s", isolate, err, said.String(), want)
		}
	}
}
