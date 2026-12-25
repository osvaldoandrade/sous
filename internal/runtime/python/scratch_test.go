package python

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// mib is a megabyte, as the quota of a scratch directory counts them.
const mib = 1 << 20

// defaultScratch is the quota of the scratch directory of an interpreter
// whose runner names none, in bytes.
const defaultScratch = int64(rt.DefaultPythonScratchMB) * mib

// writer is a function that writes files into a directory of its scratch, as
// its event says, and answers what it found and what became of the writes:
// how much room the directory had when it began, how many files it wrote
// whole, and the error that stopped it. It counts its invocations in a
// global, which tells whether the interpreter was kept.
const writer = `
import os, tempfile
runs = 0
def handler(event, ctx):
    global runs
    runs += 1
    where = event.get("dir") or tempfile.gettempdir()
    os.makedirs(where, exist_ok=True)
    room = os.statvfs(where)
    seen = {"runs": runs, "dir": where, "wrote": 0, "errno": None,
            "free": room.f_bavail * room.f_frsize, "entries": room.f_favail,
            "owner": os.stat(where).st_uid, "mode": os.stat(where).st_mode & 0o7777,
            "names": sorted(os.listdir(where))}
    if event.get("link"):
        os.symlink(event["link"], os.path.join(where, "out-%d" % runs))
    if event.get("blob"):
        seen["blob"] = os.path.getsize(event["blob"])
    try:
        for i in range(event.get("files", 0)):
            with open(os.path.join(where, "f-%d-%d" % (runs, i)), "wb") as f:
                f.write(bytes(event.get("bytes", 0)))
            seen["wrote"] += 1
    except OSError as e:
        if event.get("careless"):
            raise
        seen["errno"] = e.errno
    return seen
`

// written is what writer answered.
type written struct {
	Runs    int      `json:"runs"`
	Dir     string   `json:"dir"`
	Wrote   int      `json:"wrote"`
	Errno   *int     `json:"errno"`
	Free    int64    `json:"free"`
	Entries int64    `json:"entries"`
	Owner   int      `json:"owner"`
	Mode    int      `json:"mode"`
	Names   []string `json:"names"`
	Blob    int64    `json:"blob"`
}

// stopped is the error that stopped the writes, as "errno N", or "nothing".
func (w written) stopped() string {
	if w.Errno == nil {
		return "nothing"
	}
	return fmt.Sprintf("errno %d", *w.Errno)
}

// scratchRunner is a runner whose interpreters may hold megabytes in their
// scratch directory, besides their bundle: in namespaces of their own or as
// the user of the tests, kept for the next invocation or not.
func scratchRunner(t *testing.T, megabytes int, isolate, keep bool) *Runner {
	t.Helper()
	r := New(rt.Wiring{IsolatePython: isolate, KeepPython: keep, PythonScratchMB: megabytes})
	t.Cleanup(r.Close)
	return r
}

// write runs writer with r, as invocation n, with event, and returns what it
// answered. A nil event asks for nothing.
func write(t *testing.T, r *Runner, code []byte, n int, event map[string]any) written {
	t.Helper()
	req := invocationOf(n, "", 20*time.Second)
	asked := map[string]any{}
	maps.Copy(asked, event)
	req.Event = asked
	var got written
	body(t, r.Execute(t.Context(), code, req), &got)
	return got
}

// A runner has the quota its wiring names for the scratch directories of its
// interpreters, and 64 MB when the wiring names none.
func TestARunnerHasTheQuotaOfItsWiring(t *testing.T) {
	for megabytes, want := range map[int]int64{0: 64 * mib, -1: 64 * mib, 1: mib, 512: 512 * mib} {
		if got := New(rt.Wiring{PythonScratchMB: megabytes}).scratch; got != want {
			t.Errorf("a runner wired with a scratch of %d MB holds its interpreters to %d bytes, want %d", megabytes, got, want)
		}
	}
	if defaultScratch != 64*mib {
		t.Errorf("the default is %d bytes", defaultScratch)
	}
}

// A runner that keeps interpreters measures the scratch directory of one that
// runs as the user of the server after each answer. One that left more there
// than its quota, in bytes or in files, serves no other invocation: the next
// one gets an interpreter of its own, and the directory of the first is gone.
// One within its quota is kept, with what it wrote.
func TestAKeptInterpreterIsReplacedOnceItsScratchPassedItsQuota(t *testing.T) {
	skipIfNoPython3(t)
	// A megabyte of quota is 64 entries.
	for name, tc := range map[string]struct {
		event map[string]any
		kept  bool
	}{
		"nothing written":                {map[string]any{}, true},
		"half the quota":                 {map[string]any{"files": 2, "bytes": mib / 4}, true},
		"the whole quota":                {map[string]any{"files": 1, "bytes": mib}, true},
		"a byte more than the quota":     {map[string]any{"files": 2, "bytes": mib/2 + 1}, false},
		"twice the quota in small files": {map[string]any{"files": 32, "bytes": mib / 16}, false},
		"as many files as the quota has": {map[string]any{"files": 64}, true},
		"one file more than it has":      {map[string]any{"files": 65}, false},
		"more in a directory of its own": {map[string]any{"dir": "kept/deep/down", "files": 3, "bytes": mib / 2}, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := scratchRunner(t, 1, false, true)
			code := buildPyBundle(t, defaultManifest(), writer)
			first := write(t, r, code, 1, nil)
			// The invocation that fills the directory is served by the kept
			// interpreter, and its answer stands.
			if got := write(t, r, code, 2, tc.event); got.Runs != 2 || got.stopped() != "nothing" {
				t.Fatalf("the second invocation = %+v, stopped by %s", got, got.stopped())
			}
			third := write(t, r, code, 3, nil)
			_, err := os.Stat(first.Dir)
			if tc.kept {
				if third.Runs != 3 || third.Dir != first.Dir || err != nil {
					t.Fatalf("the interpreter was not kept: the third invocation = %+v, and its first directory: %v", third, err)
				}
				return
			}
			if third.Runs != 1 || third.Dir == first.Dir || len(third.Names) != 5 {
				t.Fatalf("the interpreter was kept with a scratch directory past its quota: the third invocation = %+v", third)
			}
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the scratch directory of the interpreter that was not kept is still there: %v", err)
			}
		})
	}
}

// The measure of a scratch directory does not follow a symbolic link: what a
// link points at, outside the directory, is not the interpreter's, and an
// interpreter with such a link is kept.
func TestTheMeasureOfAScratchDirectoryFollowsNoLinkOutOfIt(t *testing.T) {
	skipIfNoPython3(t)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "large"), make([]byte, 4*mib), 0o600); err != nil {
		t.Fatal(err)
	}
	r := scratchRunner(t, 1, false, true)
	code := buildPyBundle(t, defaultManifest(), writer)
	for n, event := range []map[string]any{{"link": outside}, {"link": filepath.Join(outside, "large")}, nil} {
		if got := write(t, r, code, n+1, event); got.Runs != n+1 {
			t.Fatalf("invocation %d = %+v: an interpreter with a link to 4 MB outside its scratch directory was not kept", n+1, got)
		}
	}
}

// No file a function writes grows beyond what its scratch directory may hold,
// in namespaces of its own or not: the write that would pass it fails with
// EFBIG, as one that would pass the memory of the function does.
func TestAFileIsAtMostAsLargeAsTheScratchMayHold(t *testing.T) {
	skipIfNoPython3(t)
	grows := `
import os, tempfile
def handler(event, ctx):
    path = os.path.join(tempfile.gettempdir(), "large")
    try:
        with open(path, "wb") as f:
            for _ in range(4):
                f.write(bytes(1 << 20))
        return "wrote %d" % os.path.getsize(path)
    except OSError as e:
        return "stopped at %d: errno %d" % (os.path.getsize(path), e.errno)
`
	kinds := map[string]bool{"as the user of the server": false}
	if isolation() == nil {
		kinds["in namespaces of its own"] = true
	}
	for name, isolate := range kinds {
		t.Run(name, func(t *testing.T) {
			// 2 MB of scratch, and 64 MB of memory.
			out := scratchRunner(t, 2, isolate, false).Execute(t.Context(), buildPyBundle(t, defaultManifest(), grows), defaultInvocation(10*time.Second))
			var got string
			body(t, out, &got)
			if want := fmt.Sprintf("stopped at %d: %s", 2*mib, errno(syscall.EFBIG)); got != want {
				t.Fatalf("a function that writes a file of 4 MB with 2 MB of scratch: %s, want %s", got, want)
			}
		})
	}
}
