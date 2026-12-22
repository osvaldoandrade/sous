//go:build linux

package python

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// An interpreter that runs as the user of the server, with isolation off,
// closes its entries under /proc to the other processes of that user:
// another interpreter, a function of another tenant maybe, cannot open its
// bridge, nor read its environment.
func TestAnUnisolatedInterpreterKeepsItsBridgeFromTheOthers(t *testing.T) {
	skipIfNoPython3(t)
	if os.Geteuid() == 0 {
		t.Skip("root opens the files of every process: this runs as another user")
	}
	r := New(rt.Wiring{})
	manifest := defaultManifest()
	manifest.Limits.TimeoutMS = 30000
	waiting := buildPyBundle(t, manifest, "import time\ndef handler(event, ctx):\n    time.sleep(25)\n")
	ctx, cancel := context.WithCancel(t.Context())
	first := make(chan rt.ExecutionOutput, 1)
	go func() { first <- r.Execute(ctx, waiting, defaultInvocation(30*time.Second)) }()
	defer func() {
		cancel()
		<-first
	}()
	waitForInterpreter(t, first)
	peer := interpreterOf(os.Getpid())
	// Once the first interpreter closed its entries, which it does before
	// any code of its function runs, this process cannot open them either.
	bridge := fmt.Sprintf("/proc/%d/fd/%d", peer, bridgeReadFD)
	for until := time.Now().Add(5 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		f, err := os.Open(bridge)
		if err == nil {
			_ = f.Close()
			continue
		}
		if errors.Is(err, fs.ErrPermission) {
			break
		}
	}

	src := `
import os
def handler(event, ctx):
    pid = event["pid"]
    tried = {}
    for name, path, flags in (
        ("read its bridge", "/proc/%d/fd/3" % pid, os.O_RDONLY | os.O_NONBLOCK),
        ("write to its bridge", "/proc/%d/fd/4" % pid, os.O_WRONLY | os.O_NONBLOCK),
        ("read its environment", "/proc/%d/environ" % pid, os.O_RDONLY),
    ):
        try:
            os.close(os.open(path, flags))
            tried[name] = "opened"
        except OSError as e:
            tried[name] = type(e).__name__
    return tried
`
	req := defaultInvocation(10 * time.Second)
	req.Event = map[string]any{"pid": peer}
	out := r.Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), req)
	var tried map[string]string
	body(t, out, &tried)
	want := map[string]string{"read its bridge": "PermissionError", "write to its bridge": "PermissionError", "read its environment": "PermissionError"}
	if !maps.Equal(tried, want) {
		t.Fatalf("the second interpreter tried the first, %d: %v", peer, tried)
	}
}

// The bootstrap of an unisolated interpreter calls prctl through _ctypes
// and leaves nothing of ctypes a function could call: no module of it
// loaded, no library opened and no function made, and importing ctypes is
// refused as before.
func TestTheBootstrapLeavesNothingOfCtypesToCall(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import gc, sys
def handler(event, ctx):
    loaded = sorted(n for n in sys.modules if n == "ctypes" or n.startswith("ctypes."))
    gc.collect()
    left = sorted({type(o).__name__ for o in gc.get_objects() if type(o).__name__ in ("CDLL", "PyDLL", "LibraryLoader", "CFunctionType", "_F")})
    try:
        import ctypes
        imported = "imported"
    except Exception as e:
        imported = type(e).__name__
    return {"loaded": loaded, "left": left, "import": imported}
`
	out := New(rt.Wiring{}).Execute(t.Context(), buildPyBundle(t, defaultManifest(), src), defaultInvocation(10*time.Second))
	var got struct {
		Loaded []string `json:"loaded"`
		Left   []string `json:"left"`
		Import string   `json:"import"`
	}
	body(t, out, &got)
	if len(got.Loaded) != 0 || len(got.Left) != 0 || got.Import != "CapabilityDenied" {
		t.Fatalf("the function found %+v", got)
	}
}
