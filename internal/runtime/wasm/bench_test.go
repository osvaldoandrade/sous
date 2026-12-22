package wasm

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// opLocalGet, opI32Add and opI32Mul are the instructions of the filler
// functions of benchModule.
const (
	opLocalGet = 0x20
	opI32Add   = 0x6A
	opI32Mul   = 0x6C
)

// benchModule returns a module whose handle answers with a static response,
// as buildEchoModule does, and that carries fillers more functions of
// arithmetic besides, so that compiling it takes the time a module of some
// size takes.
func benchModule(fillers int) []byte {
	b := &wasmBuilder{}
	tAlloc := b.addType([]byte{valI32}, []byte{valI32})
	tHandle := b.addType([]byte{valI32, valI32}, []byte{valI64})
	allocIdx := b.addFunc(tAlloc, allocBumpBody(4096))
	static := []byte(`{"statusCode":200,"headers":{},"body":"echo-ok"}`)
	b.dataBuf = static
	b.memMin = 1
	handleIdx := b.addFunc(tHandle, constReturnHandleBody(0, int32(len(static))))
	for i := range fillers {
		body := []byte{opLocalGet, 0x00}
		for k := range 24 {
			body = append(body, opI32Const)
			body = append(body, sleb128i32(int32(i*31+k))...)
			body = append(body, opI32Add, opLocalGet, 0x00, opI32Mul)
		}
		b.addFunc(tAlloc, body)
	}
	b.addExport("memory", exportMem, 0)
	b.addExport("cs_alloc", exportFunc, allocIdx)
	b.addExport("handle", exportFunc, handleIdx)
	return b.build()
}

// benchBundle is the bundle of a cs-wasm function with module.
func benchBundle(b *testing.B, module []byte) []byte {
	b.Helper()
	manifest, err := json.Marshal(defaultManifest())
	if err != nil {
		b.Fatal(err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, f := range []struct {
		name string
		data []byte
	}{{"manifest.json", manifest}, {entryFile, module}} {
		if err := tw.WriteHeader(&tar.Header{Name: f.name, Mode: 0o644, Size: int64(len(f.data))}); err != nil {
			b.Fatal(err)
		}
		if _, err := tw.Write(f.data); err != nil {
			b.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes()
}

// BenchmarkWasmRunner measures an invocation of a cs-wasm function on a
// runner that already ran it: a module of two functions, and one of about
// 215 KB.
func BenchmarkWasmRunner(b *testing.B) {
	cases := []struct {
		name    string
		fillers int
	}{
		{"small", 0},
		{"large", 1100},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			module := benchModule(tc.fillers)
			raw := benchBundle(b, module)
			runner := NewRunner(nil, nil, 0, 0, 0)
			request := invocation(time.Hour)
			ctx := context.Background()
			if out := runner.Execute(ctx, raw, request); out.Status != "success" {
				b.Fatalf("status %s: %+v", out.Status, out.Error)
			}
			b.ReportAllocs()
			for b.Loop() {
				if out := runner.Execute(ctx, raw, request); out.Status != "success" {
					b.Fatalf("status %s: %+v", out.Status, out.Error)
				}
			}
		})
	}
}

// BenchmarkWasmInProcess measures an invocation of a cs-wasm function that
// ran before as the runtimes of a program run it inside the invoker: the
// cs-js runner hands it to the cs-wasm one, and both keep their code in the
// cache of the program. The modules are those of BenchmarkWasmRunner.
func BenchmarkWasmInProcess(b *testing.B) {
	for _, tc := range []struct {
		name    string
		fillers int
	}{{"small", 0}, {"large", 1100}} {
		b.Run(tc.name, func(b *testing.B) {
			raw := benchBundle(b, benchModule(tc.fillers))
			w := rt.Wiring{Code: rt.NewCodeCache(rt.DefaultCodeCacheBytes)}
			runner := rt.New(w, rt.NewRegistry(append(rt.Placeholders(), New(w))...))
			request := invocation(time.Hour)
			ctx := context.Background()
			if out := runner.Execute(ctx, raw, request); out.Status != "success" {
				b.Fatalf("status %s: %+v", out.Status, out.Error)
			}
			b.ReportAllocs()
			for b.Loop() {
				if out := runner.Execute(ctx, raw, request); out.Status != "success" {
					b.Fatalf("status %s: %+v", out.Status, out.Error)
				}
			}
		})
	}
}
