package wasmmod

import (
	"context"
	"testing"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// A module compiles; cs_alloc hands out one block after another, aligned
// to 8; the data is in memory; and handle calls an import and keeps what it
// returns.
func TestAModuleRunsAsDescribed(t *testing.T) {
	ctx := context.Background()
	r := wazero.NewRuntime(ctx)
	defer func() { _ = r.Close(ctx) }()
	_, err := r.NewHostModuleBuilder("env").NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(func(_ context.Context, _ api.Module, stack []uint64) {
			stack[0] = api.EncodeI32(api.DecodeI32(stack[0]) - 1)
		}), []api.ValueType{api.ValueTypeI32}, []api.ValueType{api.ValueTypeI32}).
		Export("minus_one").Instantiate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m := Module{
		Imports: []Import{{Name: "minus_one", Params: []ValueType{I32}, Results: []ValueType{I32}}},
		Data:    []byte("#data"),
	}
	m.Handle = append(m.Keep(64, 0, I32Const(-6)), Answer(0, 5)...)
	mod, err := r.Instantiate(ctx, m.Build())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{AllocBase, AllocBase + 8, AllocBase + 16} {
		got, err := mod.ExportedFunction("cs_alloc").Call(ctx, 3)
		if err != nil || got[0] != want {
			t.Fatalf("cs_alloc(3) = %v, %v; want %d", got, err, want)
		}
	}
	got, err := mod.ExportedFunction("handle").Call(ctx, 0, 0)
	if err != nil || got[0] != 5 {
		t.Fatalf("handle = %v, %v; want 5", got, err)
	}
	memory, _ := mod.Memory().Read(0, 128)
	if string(memory[:5]) != "#data" {
		t.Errorf("the memory starts with %q", memory[:5])
	}
	if kept := LE64(memory, 64); kept != -7 {
		t.Errorf("kept %d, want -7", kept)
	}
}

// Fillers make a module larger without changing what it does.
func TestFillersMakeAModuleLarger(t *testing.T) {
	ctx := context.Background()
	r := wazero.NewRuntime(ctx)
	defer func() { _ = r.Close(ctx) }()
	plain := Module{Handle: ReturnEmpty}.Build()
	filled := Module{Handle: ReturnEmpty, Fillers: 100}.Build()
	if grown := len(filled) - len(plain); grown < 100*150 || grown > 100*250 {
		t.Fatalf("100 fillers added %d bytes", grown)
	}
	mod, err := r.Instantiate(ctx, filled)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := mod.ExportedFunction("handle").Call(ctx, 0, 0); err != nil || got[0] != 0 {
		t.Fatalf("handle = %v, %v", got, err)
	}
}
