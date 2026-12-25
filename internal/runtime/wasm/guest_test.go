package wasm

import (
	"context"
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// The memory of a guest, as its test lays it out.
const (
	// guestData is where the bytes a test places start.
	guestData = 16
	// guestResults is where a guest keeps what its calls return: call i at
	// guestResults + 8*i.
	guestResults = 2048
	// guestAnswer is how much of its memory a guest answers with, from 0.
	guestAnswer = 32768
	// untouched is the byte a buffer for the host is filled with, so that a
	// test sees what the host wrote.
	untouched = 0xaa
)

// guest is a module that makes host calls in order, keeps what each returns
// and answers with its memory, so that a test reads what the calls returned
// and what the host wrote there. It goes through the runner like any
// module.
type guest struct {
	mod   wasmmod.Module
	calls int32
}

func newGuest() *guest {
	data := make([]byte, guestData)
	data[0] = '#' // the memory it answers is not JSON
	return &guest{mod: wasmmod.Module{Data: data}}
}

// bytes places b in the memory of the guest and returns the instructions
// that push its address and its length.
func (g *guest) bytes(b []byte) [][]byte {
	at := g.place(b)
	return [][]byte{wasmmod.I32Const(at), wasmmod.I32Const(int32(len(b)))}
}

// text is bytes of s.
func (g *guest) text(s string) [][]byte { return g.bytes([]byte(s)) }

// buffer reserves size bytes for the host to write in, filled with
// untouched, and returns their address.
func (g *guest) buffer(size int) int32 {
	return g.place(slices.Repeat([]byte{untouched}, size))
}

func (g *guest) place(b []byte) int32 {
	for len(g.mod.Data)%8 != 0 {
		g.mod.Data = append(g.mod.Data, 0)
	}
	at := int32(len(g.mod.Data))
	g.mod.Data = append(g.mod.Data, b...)
	if len(g.mod.Data) > guestResults {
		panic("the data of the guest runs into its results")
	}
	return at
}

// imported returns the index of the import name, which it adds when the
// guest does not have it yet.
func (g *guest) imported(name string) int {
	fn := slices.IndexFunc(g.mod.Imports, func(imp wasmmod.Import) bool { return imp.Name == name })
	if fn < 0 {
		fn = len(g.mod.Imports)
		g.mod.Imports = append(g.mod.Imports, importOf(name))
	}
	return fn
}

// call makes the guest call the import name with args, instructions that
// push its arguments, and returns the number of the call.
func (g *guest) call(name string, args ...[]byte) int {
	fn := g.imported(name)
	n := g.calls
	g.calls++
	g.mod.Handle = append(g.mod.Handle, g.mod.Keep(guestResults+8*n, fn, args...)...)
	return int(n)
}

// build returns the module, which answers with its memory once it made its
// calls.
func (g *guest) build() []byte {
	m := g.mod
	m.Handle = append(slices.Clone(m.Handle), wasmmod.Answer(0, guestAnswer)...)
	return m.Build()
}

// run runs the guest under manifest with r, and returns the outcome and,
// when the guest answered, its memory.
func (g *guest) run(ctx context.Context, t *testing.T, r *Runner, manifest domain.Manifest) (rt.ExecutionOutput, guestMemory) {
	t.Helper()
	return g.runAs(ctx, t, r, manifest, invocation(5*time.Second))
}

// runAs is run for the invocation request.
func (g *guest) runAs(ctx context.Context, t *testing.T, r *Runner, manifest domain.Manifest, request domain.InvocationRequest) (rt.ExecutionOutput, guestMemory) {
	t.Helper()
	out := r.Execute(ctx, buildWasmBundle(t, g.build(), manifest), request)
	if out.Status != "success" || out.Result == nil {
		return out, nil
	}
	if len(out.Result.Body) != guestAnswer {
		t.Fatalf("the guest answered %d bytes, not its memory", len(out.Result.Body))
	}
	return out, guestMemory(out.Result.Body)
}

// guestRunner is a runner whose result holds the memory of a guest.
func guestRunner(kv rt.KVProvider, codeq rt.CodeQProvider) *Runner {
	return NewRunner(kv, codeq, 4<<20, 0, 0)
}

// guestMemory is the memory a guest answered with.
type guestMemory []byte

// returned is what call n returned.
func (m guestMemory) returned(n int) int64 {
	return wasmmod.LE64(m, guestResults+8*int32(n))
}

// u32 is the little-endian u32 at addr.
func (m guestMemory) u32(addr int32) uint32 {
	return binary.LittleEndian.Uint32(m[addr:])
}

// buf is the bytes the buffer descriptor at addr points at, and whether it
// is {0, 0}.
func (m guestMemory) buf(t *testing.T, addr int32) (string, bool) {
	t.Helper()
	ptr, length := m.u32(addr), m.u32(addr+4)
	if ptr == 0 && length == 0 {
		return "", true
	}
	if uint64(ptr)+uint64(length) > uint64(len(m)) {
		t.Fatalf("the buffer at %d points at %d bytes at %d, beyond what the guest answered", addr, length, ptr)
	}
	return string(m[ptr : ptr+length]), false
}

// importOf is the import of a host call: its name and the type the ABI
// gives it.
func importOf(name string) wasmmod.Import {
	i32, i64 := wasmmod.I32, wasmmod.I64
	types := map[string][2][]wasmmod.ValueType{
		"cs_log_write":         {{i32, i32, i32}, {i32}},
		"cs_kv_get":            {{i32, i32}, {i64}},
		"cs_kv_get2":           {{i32, i32, i32}, {i32}},
		"cs_kv_set":            {{i32, i32, i32, i32, i32}, {i32}},
		"cs_kv_del":            {{i32, i32}, {i32}},
		"cs_kv_incr":           {{i32, i32, i64, i32, i32}, {i32}},
		"cs_kv_set_if":         {{i32, i32, i32, i32, i32, i32, i32, i32}, {i32}},
		"cs_codeq_publish":     {{i32, i32, i32, i32}, {i32}},
		"cs_http_fetch":        {{i32, i32}, {i64}},
		"cs_http_fetch2":       {{i32, i32, i32}, {i32}},
		"cs_env_get":           {{i32, i32, i32}, {i32}},
		"cs_env_list":          {{i32}, {i32}},
		"cs_last_error":        {{i32}, {i32}},
		"cs_fail":              {{i32, i32}, nil},
		"cs_invoke":            {{i32, i32, i32}, {i32}},
		"cs_fail_last":         {nil, nil},
		"cs_cadence_heartbeat": {{i32, i32}, {i32}},

		"cs_cadence_start_workflow":             {{i32, i32, i32}, {i32}},
		"cs_cadence_signal_workflow":            {{i32, i32}, {i32}},
		"cs_cadence_signal_with_start_workflow": {{i32, i32, i32}, {i32}},
		"cs_cadence_query_workflow":             {{i32, i32, i32}, {i32}},
		"cs_cadence_cancel_workflow":            {{i32, i32}, {i32}},
		"cs_cadence_terminate_workflow":         {{i32, i32}, {i32}},
		"cs_cadence_describe_workflow":          {{i32, i32, i32}, {i32}},
		"cs_cadence_workflow_result":            {{i32, i32, i32}, {i32}},
	}
	sig, ok := types[name]
	if !ok {
		panic("no host call " + name)
	}
	return wasmmod.Import{Name: name, Params: sig[0], Results: sig[1]}
}

// at is the instruction that pushes the address addr.
func at(addr int32) []byte { return wasmmod.I32Const(addr) }
