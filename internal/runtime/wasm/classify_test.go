package wasm

import (
	"context"
	"errors"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// slowStorageKV fails its reads with an error whose text names a timeout,
// while the function still has time.
type slowStorageKV struct{ *rt.MemoryKV }

func (slowStorageKV) Get(context.Context, string, string) (string, error) {
	return "", errors.New("storage read timeout")
}

// buildImportModule returns a module that imports name from env.
func buildImportModule(t *testing.T, name string) []byte {
	t.Helper()
	b := &wasmBuilder{}
	tFn := b.addType([]byte{valI32}, []byte{valI32})
	b.addImport(hostName, name, tFn)
	b.memMin = 1
	b.addExport("memory", exportMem, 0)
	return b.build()
}

// Only the deadline of the invocation makes a timeout: not the text of an
// error, which a module or a service it depends on chooses.
func TestOnlyTheDeadlineMakesAModuleTimeOut(t *testing.T) {
	cases := map[string]struct {
		runner  *Runner
		module  []byte
		errType string
		code    cserrors.Code
	}{
		"a failed call whose error names a timeout": {
			runner: NewRunner(slowStorageKV{rt.NewMemoryKV()}, nil, 0, 0, 0), module: buildKVModule(t),
			errType: "Exception", code: cserrors.CSRuntimeException,
		},
		"a forbidden import that names a timeout": {
			runner: NewRunner(nil, nil, 0, 0, 0), module: buildImportModule(t, "cs_timeout"),
			errType: "ForbiddenImport", code: cserrors.CSRuntimeCapDenied,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out := tc.runner.Execute(context.Background(), buildWasmBundle(t, tc.module, defaultManifest()), invocation(2*time.Second))
			if out.Status != "error" || out.Error == nil || out.Error.Type != tc.errType || out.ResolvedCode != tc.code {
				t.Fatalf("outcome = %s %+v (%s), want error %s (%s)", out.Status, out.Error, out.ResolvedCode, tc.errType, tc.code)
			}
		})
	}
}

// buildSpinningModule returns a module whose handle never returns.
func buildSpinningModule(t *testing.T) []byte {
	t.Helper()
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	allocIdx := b.addFunc(tAlloc, allocBumpBody(4096))
	// loop br 0 end unreachable
	handleIdx := b.addFunc(tHandle, []byte{0x03, 0x40, 0x0C, 0x00, opEnd, 0x00})
	b.memMin = 1
	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

// A module that runs past its deadline times out.
func TestAModulePastItsDeadlineTimesOut(t *testing.T) {
	r := NewRunner(nil, nil, 0, 0, 0)
	out := r.Execute(context.Background(), buildWasmBundle(t, buildSpinningModule(t), defaultManifest()), invocation(100*time.Millisecond))
	if out.Status != "timeout" || out.Error == nil || out.Error.Type != "Timeout" || out.ResolvedCode != cserrors.CSRuntimeTimeout {
		t.Fatalf("outcome = %s %+v (%s), want timeout Timeout", out.Status, out.Error, out.ResolvedCode)
	}
}
