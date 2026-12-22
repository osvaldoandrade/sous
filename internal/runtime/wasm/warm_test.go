package wasm

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// The tests of this file hold the runner to what each invocation had when
// it ran in a wazero runtime of its own, now that the runtime and the host
// module of a runner serve all its invocations.

// globalModule returns a module whose handle adds 1000 to its global, the
// next block cs_alloc hands out, and answers the four bytes of the sum.
func globalModule() []byte {
	handle := []byte{0x23, 0x00} // global.get 0
	handle = append(handle, wasmmod.I32Const(1000)...)
	handle = append(handle, 0x6a, 0x24, 0x00) // i32.add; global.set 0
	handle = append(handle, wasmmod.I32Const(0)...)
	handle = append(handle, 0x23, 0x00, 0x36, 0x02, 0x00) // global.get 0; i32.store
	handle = append(handle, wasmmod.Answer(0, 4)...)
	return wasmmod.Module{Handle: handle}.Build()
}

// An invocation finds the globals of a module as the module declares them,
// whatever the invocation before wrote to them.
func TestAModuleFindsNoGlobalOfTheLastInvocation(t *testing.T) {
	r := New(rt.Wiring{Code: rt.NewCodeCache(rt.DefaultCodeCacheBytes)})
	raw := buildWasmBundle(t, globalModule(), defaultManifest())
	var first string
	for i := range 3 {
		body, out := runBody(t.Context(), r, raw)
		if out.Status != "success" {
			t.Fatalf("run %d = %s %+v", i, out.Status, out.Error)
		}
		if i == 0 {
			first = body
			continue
		}
		if body != first {
			t.Fatalf("run %d found the global at %x, the first at %x", i, body, first)
		}
	}
}

// A module that runs past its deadline ends its own invocation and nothing
// else: the invocations that follow on the same runner run.
func TestATimeoutEndsTheInvocationAndNotTheRunner(t *testing.T) {
	r := NewRunner(nil, nil, 0, 0, 0)
	spinning := buildWasmBundle(t, buildSpinningModule(t), defaultManifest())
	echo := buildWasmBundle(t, buildEchoModule(t), defaultManifest())
	for i := range 2 {
		out := r.Execute(t.Context(), spinning, invocation(50*time.Millisecond))
		if out.Status != "timeout" || out.ResolvedCode != cserrors.CSRuntimeTimeout {
			t.Fatalf("spin %d = %s %+v (%s)", i, out.Status, out.Error, out.ResolvedCode)
		}
		if body, out := runBody(t.Context(), r, echo); body != "echo-ok" {
			t.Fatalf("the run after spin %d answered %q: %s %+v", i, body, out.Status, out.Error)
		}
	}
}

// A module whose caller went away stops, and the invocations that follow on
// the same runner run.
func TestACanceledInvocationEndsAloneOnTheRunner(t *testing.T) {
	r := NewRunner(nil, nil, 0, 0, 0)
	spinning := buildWasmBundle(t, buildSpinningModule(t), defaultManifest())
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	if out := r.Execute(ctx, spinning, invocation(5*time.Second)); out.Status == "success" || out.Error == nil || out.Error.Type != rt.ErrorTypeCanceled {
		t.Fatalf("a canceled spin = %s %+v", out.Status, out.Error)
	}
	if body, out := runBody(t.Context(), r, buildWasmBundle(t, buildEchoModule(t), defaultManifest())); body != "echo-ok" {
		t.Fatalf("the run after the cancellation answered %q: %s %+v", body, out.Status, out.Error)
	}
}

// The memory limit is each invocation's: invocations of the same compiled
// module with different limits, one after the other, each get theirs.
func TestEachInvocationHasItsOwnMemoryLimit(t *testing.T) {
	manifest := defaultManifest()
	manifest.Limits.MemoryMB = 1024
	// 20 MiB declared.
	raw := buildWasmBundle(t, wasmmod.Module{MinPages: 320, Handle: wasmmod.ReturnEmpty}.Build(), manifest)
	r := New(rt.Wiring{Code: rt.NewCodeCache(rt.DefaultCodeCacheBytes)})
	for i, limit := range []int{16, 32, 16, 32} {
		ctx := rt.WithLimits(t.Context(), rt.Limits{MemoryMB: limit})
		out := r.Execute(ctx, raw, invocation(5*time.Second))
		refused := out.Error != nil && out.Error.Type == rt.ErrorTypeMemoryLimit && out.Error.Message == rt.MemoryLimitMessage(limit)
		if (limit < 20) != refused || (limit >= 20 && out.Status != "success") {
			t.Fatalf("run %d with %d MB = %s %+v", i, limit, out.Status, out.Error)
		}
	}
}

// Invocations that run at once on the same runner each have their host
// calls served by their own host: each reads the secrets of its own.
func TestInvocationsAtOnceReachTheirOwnHost(t *testing.T) {
	g := newGuest()
	value := g.buffer(8)
	g.call("cs_env_get", append(g.text("NAME"), at(value))...)
	raw := buildWasmBundle(t, g.build(), defaultManifest())
	r := guestRunner(nil, nil)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			want := fmt.Sprintf("value-%d", i)
			ctx := rt.WithEnv(t.Context(), map[string]string{"NAME": want})
			for range 5 {
				out := r.Execute(ctx, raw, invocation(5*time.Second))
				if out.Status != "success" || out.Result == nil {
					t.Errorf("status = %s, error = %+v", out.Status, out.Error)
					return
				}
				mem := guestMemory(out.Result.Body)
				ptr, length := mem.u32(value), mem.u32(value+4)
				if got := string(mem[ptr : ptr+length]); got != want {
					t.Errorf("an invocation with NAME=%s read %q", want, got)
					return
				}
			}
		})
	}
	wg.Wait()
}

// blockingKV holds every read until it is let go, and says when one comes.
type blockingKV struct {
	*rt.MemoryKV
	entered chan struct{}
	release chan struct{}
}

func (k blockingKV) Get(ctx context.Context, tenant, key string) (string, error) {
	k.entered <- struct{}{}
	<-k.release
	return k.MemoryKV.Get(ctx, tenant, key)
}

// The cache may let go of a module while an invocation runs it: the
// invocation ends as it would have, and the next one compiles the module
// again.
func TestAModuleTheCacheLetsGoOfWhileItRunsFinishes(t *testing.T) {
	g := newGuest()
	g.call("cs_kv_get2", append(g.text("ctr:k"), at(g.buffer(8)))...)
	reader, echo := g.build(), buildEchoModule(t)
	// Room for one of the two modules.
	code := rt.NewCodeCache(int64(max(len(reader), len(echo))) * compiledBytesPerByte)
	kv := blockingKV{MemoryKV: rt.NewMemoryKV(), entered: make(chan struct{}), release: make(chan struct{})}
	r := New(rt.Wiring{KV: kv, Code: code, MaxResultBytes: 4 << 20})
	readerRaw := buildWasmBundle(t, reader, defaultManifest())

	done := make(chan rt.ExecutionOutput, 1)
	go func() { done <- r.Execute(t.Context(), readerRaw, invocation(5*time.Second)) }()
	<-kv.entered
	// The echo module takes the room of the one that runs.
	if body, out := runBody(t.Context(), r, buildWasmBundle(t, echo, defaultManifest())); body != "echo-ok" {
		t.Fatalf("the echo module answered %q: %s %+v", body, out.Status, out.Error)
	}
	close(kv.release)
	if out := <-done; out.Status != "success" {
		t.Fatalf("the module the cache let go of while it ran = %s %+v", out.Status, out.Error)
	}
	go func() { <-kv.entered }()
	if out := r.Execute(t.Context(), readerRaw, invocation(5*time.Second)); out.Status != "success" {
		t.Fatalf("the module run again = %s %+v", out.Status, out.Error)
	}
	if stats := code.Stats(); stats.Misses != 3 || stats.Entries != 1 {
		t.Fatalf("the cache has %+v", stats)
	}
}
