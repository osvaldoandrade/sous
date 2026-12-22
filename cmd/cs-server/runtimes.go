package main

import (
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/runtime/python"
	"github.com/osvaldoandrade/sous/internal/runtime/wasm"
)

// newRuntimes builds the runtimes cs-server runs functions on besides cs-js,
// wired as w says: the cs-wasm and cs-python adapters, over a slot for every
// runtime the manifest accepts. The invoker role calls it once with what it
// gives functions in its own process, and a function's process calls it
// once with what it gives them there (worker.RunIfChild). No runtime
// registers itself.
func newRuntimes(w runtime.Wiring) *runtime.Registry {
	return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), python.New(w))...)
}

var _ runtime.Assembler = newRuntimes
