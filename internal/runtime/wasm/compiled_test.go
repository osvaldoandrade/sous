package wasm

import (
	"context"
	"sync"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// Instructions of the module of statefulModule.
const (
	opIf       = 0x04
	opElse     = 0x05
	opI32Load8 = 0x2D // i32.load8_u
	opI32Store = 0x3A // i32.store8
	blockI64   = 0x7E
)

// statefulModule returns a module whose handle answers "first" when a byte
// of its memory is zero and sets it, and "again" when it finds it set: what
// an invocation finds of the one before.
func statefulModule(t *testing.T) []byte {
	t.Helper()
	first := []byte(`{"statusCode":200,"headers":{},"body":"first"}`)
	again := []byte(`{"statusCode":200,"headers":{},"body":"again"}`)
	const flag = 512
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	allocIdx := b.addFunc(tAlloc, allocBumpBody(4096))
	b.dataBuf = append(append([]byte{}, first...), again...)
	b.memMin = 1

	body := []byte{opI32Const}
	body = append(body, sleb128i32(flag)...)
	body = append(body, opI32Load8, 0x00, 0x00, opIf, blockI64)
	body = append(body, constReturnHandleBody(int32(len(first)), int32(len(again)))...)
	body = append(body, opElse, opI32Const)
	body = append(body, sleb128i32(flag)...)
	body = append(body, opI32Const, 0x01, opI32Store, 0x00, 0x00)
	body = append(body, constReturnHandleBody(0, int32(len(first)))...)
	body = append(body, opEnd)
	handleIdx := b.addFunc(tHandle, body)

	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

// runBody runs the module of raw and returns the body it answered with.
func runBody(ctx context.Context, r *Runner, raw []byte) (string, rt.ExecutionOutput) {
	out := r.Execute(ctx, raw, invocation(5*time.Second))
	if out.Status != "success" || out.Result == nil {
		return "", out
	}
	return out.Result.Body, out
}

// Every invocation runs the module in a runtime and an instance of its own,
// also when its compiled code comes from the cache: none finds the memory
// another one left.
func TestAModuleFindsNothingOfTheLastInvocation(t *testing.T) {
	r := New(rt.Wiring{})
	raw := buildWasmBundle(t, statefulModule(t), defaultManifest())
	for i := range 3 {
		if body, out := runBody(t.Context(), r, raw); body != "first" {
			t.Fatalf("run %d answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
}

// Invocations that run the same compiled module at once run apart too.
func TestInvocationsOfTheSameModuleRunApart(t *testing.T) {
	r := New(rt.Wiring{})
	raw := buildWasmBundle(t, statefulModule(t), defaultManifest())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 5 {
				if body, out := runBody(t.Context(), r, raw); body != "first" {
					t.Errorf("a run answered %q: %s %+v", body, out.Status, out.Error)
					return
				}
			}
		})
	}
	wg.Wait()
}

// A module is compiled once, by the first invocation, and kept compiled in
// the cache the program gave the runtime for the invocations that follow.
func TestAModuleIsCompiledOnce(t *testing.T) {
	code := rt.NewCodeCache(rt.DefaultCodeCacheBytes)
	r := New(rt.Wiring{Code: code})
	echo := buildEchoModule(t)
	raw := buildWasmBundle(t, echo, defaultManifest())
	for range 3 {
		if body, out := runBody(t.Context(), r, raw); body != "echo-ok" {
			t.Fatalf("the module answered %q: %s %+v", body, out.Status, out.Error)
		}
	}
	want := rt.CodeCacheStats{MaxBytes: rt.DefaultCodeCacheBytes, Entries: 1, Bytes: int64(len(echo)) * compiledBytesPerByte, Hits: 2, Misses: 1}
	if stats := code.Stats(); stats != want {
		t.Fatalf("after three runs the cache has %+v, want %+v", stats, want)
	}
	if body, out := runBody(t.Context(), r, buildWasmBundle(t, statefulModule(t), defaultManifest())); body != "first" {
		t.Fatalf("another module answered %q: %s %+v", body, out.Status, out.Error)
	}
	if stats := code.Stats(); stats.Entries != 2 || stats.Misses != 2 {
		t.Fatalf("after another module the cache has %+v", stats)
	}
}

// A module the cache let go of is compiled again when it runs again, and a
// module larger than the whole cache runs all the same, compiled at every
// invocation.
func TestAModuleRunsWhateverTheCacheKeeps(t *testing.T) {
	echo, stateful := buildEchoModule(t), statefulModule(t)
	// Room for one of the two modules.
	code := rt.NewCodeCache(int64(max(len(echo), len(stateful))) * compiledBytesPerByte)
	r := New(rt.Wiring{Code: code})
	runs := []struct {
		raw  []byte
		want string
	}{
		{buildWasmBundle(t, echo, defaultManifest()), "echo-ok"},
		{buildWasmBundle(t, stateful, defaultManifest()), "first"},
		{buildWasmBundle(t, echo, defaultManifest()), "echo-ok"},
		{buildWasmBundle(t, stateful, defaultManifest()), "first"},
	}
	for i, run := range runs {
		if body, out := runBody(t.Context(), r, run.raw); body != run.want {
			t.Fatalf("run %d answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
	if stats := code.Stats(); stats.Entries != 1 || stats.Misses != 4 {
		t.Fatalf("a cache with room for one module has %+v", stats)
	}

	none := rt.NewCodeCache(1)
	r = New(rt.Wiring{Code: none})
	for i := range 2 {
		if body, out := runBody(t.Context(), r, runs[0].raw); body != "echo-ok" {
			t.Fatalf("run %d without room answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
	if stats := none.Stats(); stats.Entries != 0 {
		t.Fatalf("a cache without room has %+v", stats)
	}
}

// Run as the runtimes of a program run it, an invocation of a module says
// how long it spent having the module compiled, and whether the cache held
// it.
func TestTheOutcomeSaysHowLongTheModuleTookToCompile(t *testing.T) {
	w := rt.Wiring{Code: rt.NewCodeCache(rt.DefaultCodeCacheBytes)}
	runner := rt.New(w, rt.NewRegistry(append(rt.Placeholders(), New(w))...))
	raw := buildWasmBundle(t, buildEchoModule(t), defaultManifest())
	for i, found := range []bool{false, true} {
		out := runner.Execute(t.Context(), raw, invocation(5*time.Second))
		if out.Status != "success" {
			t.Fatalf("run %d = %s %+v", i, out.Status, out.Error)
		}
		timing := out.Timing
		hits, misses := 0, 1
		if found {
			hits, misses = 1, 0
		}
		if timing.CodeHits != hits || timing.CodeMisses != misses || timing.Compile <= 0 || timing.Ran < timing.Compile {
			t.Fatalf("run %d took %+v", i, timing)
		}
	}
}
