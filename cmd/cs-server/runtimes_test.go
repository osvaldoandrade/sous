package main

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// cs-server knows every runtime the manifest accepts, runs cs-wasm and
// cs-python on their adapters, and leaves cs-js to the runner that
// dispatches.
func TestTheServerWiresEveryRuntime(t *testing.T) {
	runtimes := newRuntimes(runtime.Wiring{})
	for _, name := range domain.SupportedManifestRuntimes {
		if !runtimes.Has(name) {
			t.Errorf("cs-server does not know the runtime %s", name)
		}
	}
	for _, name := range []string{domain.RuntimeCSWASM, domain.RuntimeCSPython} {
		if _, ok := runtimes.Executor(name); !ok {
			t.Errorf("cs-server has no adapter for %s", name)
		}
	}
	if _, ok := runtimes.Executor(domain.RuntimeCSJS); ok {
		t.Error("the cs-js entry runs functions: the cs-js runner would hand them to itself")
	}
}
