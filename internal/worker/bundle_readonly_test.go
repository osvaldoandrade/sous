//go:build linux || darwin

package worker

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// readOnly returns raw in memory that can be read and not written: whoever
// writes to it ends the process.
func readOnly(t *testing.T, raw []byte) []byte {
	t.Helper()
	page := os.Getpagesize()
	mem, err := syscall.Mmap(-1, 0, (len(raw)+page-1)/page*page, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Munmap(mem) })
	copy(mem, raw)
	if err := syscall.Mprotect(mem, syscall.PROT_READ); err != nil {
		t.Fatal(err)
	}
	return mem[:len(raw):len(raw)]
}

// The runtimes only read the bytes of the bundle they are given, on the first
// invocation, which unpacks and hashes them, as on those that find the bundle
// open: every runtime runs a function whose bundle lies in memory that cannot
// be written. That is the half of the rule of runtime.OpenBundles that the
// runtimes keep; their callers keep the other.
func TestTheRuntimesOnlyReadTheBytesOfABundle(t *testing.T) {
	answer := []byte(`{"statusCode":200,"headers":{},"body":"ok"}`)
	for name, raw := range map[string]func(t *testing.T) []byte{
		domain.RuntimeCSJS: func(t *testing.T) []byte {
			return jsBundle(t, 64, `export default function() { return { statusCode: 200, body: "ok" } }`)
		},
		domain.RuntimeCSWASM: func(t *testing.T) []byte {
			return wasmBundle(t, 64, wasmmod.Module{Data: answer, Handle: wasmmod.Answer(0, uint32(len(answer)))}.Build())
		},
		domain.RuntimeCSPython: func(t *testing.T) []byte {
			if _, err := exec.LookPath("python3"); err != nil {
				t.Skipf("python3 not on PATH: %v", err)
			}
			return pyBundle(t, 64, "def handler(event, ctx):\n    return {\"statusCode\": 200, \"headers\": {}, \"body\": \"ok\"}\n")
		},
	} {
		t.Run(name, func(t *testing.T) {
			protected := readOnly(t, raw(t))
			c := keptChild(t)
			c.assemble = func(w runtime.Wiring) *runtime.Registry {
				interpreters := python.New(w)
				t.Cleanup(interpreters.Close)
				return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), interpreters)...)
			}
			run := runMessage{
				Request:  jobFor("acme", protected, 64, time.Minute).Request,
				MemoryMB: 64, MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
			}
			for i := range 3 {
				if out := runIn(c, run, protected); out.Status != "success" || out.Result == nil || out.Result.Body != "ok" {
					t.Fatalf("invocation %d on a bundle that cannot be written = %s %+v %+v", i, out.Status, out.Result, out.Error)
				}
			}
		})
	}
}
