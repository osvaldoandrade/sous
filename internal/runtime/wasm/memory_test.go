package wasm

import (
	"context"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// A module gets the memory its function may use and no more: one that asks
// for more is refused, and when it fails for that it fails by name.
func TestAModuleCannotGrowPastItsMemoryLimit(t *testing.T) {
	manifest := defaultManifest() // 16 MB
	r := NewRunner(nil, nil, 0, 0, 0)

	hungry := buildWasmBundle(t, wasmmod.Module{Handle: wasmmod.GrowUntilRefused(wasmmod.Trap...)}.Build(), manifest)
	out := r.Execute(context.Background(), hungry, invocation(5*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeMemoryLimit || out.ResolvedCode != cserrors.CSRuntimeMemory {
		t.Fatalf("a module that runs out of memory = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}
	if out.Error.Message != rt.MemoryLimitMessage(16) {
		t.Fatalf("message = %q", out.Error.Message)
	}

	// The same appetite, taken gracefully: the refusal is an answer of -1,
	// and a module that goes on from it has not failed.
	polite := buildWasmBundle(t, wasmmod.Module{Handle: wasmmod.GrowUntilRefused(wasmmod.ReturnEmpty...)}.Build(), manifest)
	if out := r.Execute(context.Background(), polite, invocation(5*time.Second)); out.Status != "success" {
		t.Fatalf("a module that takes the refusal = %s %+v", out.Status, out.Error)
	}

	// A module that took the refusal and then failed for another reason, an
	// answer that points outside its memory, failed for that reason.
	astray := buildWasmBundle(t, wasmmod.Module{Handle: wasmmod.GrowUntilRefused(0x42, 0x7f)}.Build(), manifest)
	if out := r.Execute(context.Background(), astray, invocation(5*time.Second)); out.Status != "error" || out.Error.Type != "Exception" || out.ResolvedCode == cserrors.CSRuntimeMemory {
		t.Fatalf("a module refused memory that then answers astray = %s %+v (%s)", out.Status, out.Error, out.ResolvedCode)
	}

	// A module that traps for another reason is not blamed on memory.
	broken := buildWasmBundle(t, wasmmod.Module{Handle: wasmmod.Trap}.Build(), manifest)
	if out := r.Execute(context.Background(), broken, invocation(5*time.Second)); out.Status != "error" || out.Error.Type != "Exception" {
		t.Fatalf("a module that traps = %s %+v", out.Status, out.Error)
	}
}

// The limit is the version's when the invoker says so, not the manifest's.
func TestTheMemoryLimitOfTheVersionWins(t *testing.T) {
	manifest := defaultManifest()
	manifest.Limits.MemoryMB = 1024
	// 20 MiB declared: within the manifest's limit, beyond the version's.
	module := wasmmod.Module{MinPages: 320, Handle: wasmmod.ReturnEmpty}.Build()
	raw := buildWasmBundle(t, module, manifest)
	r := NewRunner(nil, nil, 0, 0, 0)

	if out := r.Execute(context.Background(), raw, invocation(5*time.Second)); out.Status != "success" {
		t.Fatalf("within the manifest's limit = %s %+v", out.Status, out.Error)
	}
	ctx := rt.WithLimits(context.Background(), rt.Limits{MemoryMB: 16})
	out := r.Execute(ctx, raw, invocation(5*time.Second))
	if out.Status != "error" || out.Error == nil || out.Error.Type != rt.ErrorTypeMemoryLimit || out.Error.Message != rt.MemoryLimitMessage(16) {
		t.Fatalf("a module that declares more than it may have = %s %+v", out.Status, out.Error)
	}
}

// What a module is given is what it asked for: its pages keep their content
// when it grows, and the new ones are empty.
func TestLimitedMemoryGrowsLikeMemory(t *testing.T) {
	limiter := &memoryLimiter{limit: 4 << 16}
	mem := limiter.Allocate(1<<16, 1<<32)
	first := mem.Reallocate(1 << 16)
	if len(first) != 1<<16 {
		t.Fatalf("the first page has %d bytes", len(first))
	}
	first[0], first[1<<16-1] = 7, 9
	grown := mem.Reallocate(3 << 16)
	if len(grown) != 3<<16 || grown[0] != 7 || grown[1<<16-1] != 9 {
		t.Fatalf("grown to %d bytes, first page %d..%d", len(grown), grown[0], grown[1<<16-1])
	}
	for i := 1 << 16; i < len(grown); i++ {
		if grown[i] != 0 {
			t.Fatalf("byte %d of the new pages is %d", i, grown[i])
		}
	}
	if cap(grown) > 4<<16 {
		t.Fatalf("%d bytes are set aside for a module limited to %d", cap(grown), 4<<16)
	}
	if got := mem.Reallocate(4 << 16); len(got) != 4<<16 || cap(got) != 4<<16 || limiter.exceeded.Load() {
		t.Fatalf("growing to the limit itself: %d bytes of %d set aside, exceeded=%v", len(got), cap(got), limiter.exceeded.Load())
	}
	if got := mem.Reallocate(4<<16 + 1); got != nil || !limiter.exceeded.Load() {
		t.Fatalf("growing past the limit gave %d bytes, exceeded=%v", len(got), limiter.exceeded.Load())
	}
	// A refused module keeps what it had.
	if got := mem.Reallocate(4 << 16); len(got) != 4<<16 || got[0] != 7 {
		t.Fatalf("after a refusal the memory has %d bytes", len(got))
	}
}

type armedGuard struct{ limits []int64 }

func (g *armedGuard) Arm(limit int64) { g.limits = append(g.limits, limit) }

// In a process of its own the module's memory is the limiter's to keep; the
// guard of the process is armed for that and for what the runtime needs to
// compile and run the module.
func TestTheRunnerArmsTheGuardWithRoomForTheRuntime(t *testing.T) {
	guard := &armedGuard{}
	ctx := rt.WithLimits(rt.WithMemoryGuard(context.Background(), guard), rt.Limits{MemoryMB: 48})
	raw := buildWasmBundle(t, wasmmod.Module{Handle: wasmmod.ReturnEmpty}.Build(), defaultManifest())
	if out := NewRunner(nil, nil, 0, 0, 0).Execute(ctx, raw, invocation(5*time.Second)); out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	if len(guard.limits) != 1 || guard.limits[0] != 48<<20+runtimeOverheadBytes {
		t.Fatalf("the guard was armed with %v", guard.limits)
	}
}
