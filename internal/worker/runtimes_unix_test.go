//go:build unix

package worker

import (
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

// testRuntimes are the runtimes of the test binary when a Pool starts it to
// run a function: those of cs-server.
func testRuntimes(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), python.New(w))...)
}
