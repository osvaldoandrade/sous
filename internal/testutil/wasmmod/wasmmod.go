// Package wasmmod assembles small WebAssembly modules for tests of the
// cs-wasm runtime, so that no compiler is needed to run them.
//
// Every module exports "memory", "cs_alloc" and "handle", as the runtime
// expects of a function. cs_alloc hands out blocks of memory from AllocBase
// on, each after the last and aligned to 8 bytes, so that a module may be
// given several. A module may import functions from env, which handle calls
// by their index, and may start with data in its memory.
package wasmmod

import (
	"bytes"
	"encoding/binary"
)

// AllocBase is the address of the first block cs_alloc hands out.
const AllocBase = 4096

// Module describes a function module.
type Module struct {
	// MinPages is the memory the module declares, in pages of 64 KiB.
	MinPages uint32
	// Imports are the functions the module imports from env. Function i of
	// the module is Imports[i], which handle calls with Call(i).
	Imports []Import
	// Data is what the memory holds from address 0 when the module starts.
	Data []byte
	// Handle is the body of handle(ptr, len i32) i64, without its end.
	Handle []byte
	// Alloc is the body of cs_alloc(size i32) i32, without its end; nil
	// hands out blocks from AllocBase on.
	Alloc []byte
	// Fillers is how many functions of arithmetic, which nothing calls, the
	// module carries besides, so that it has the size of a module built
	// with a library: about 190 bytes each.
	Fillers int
}

// ValueType is the type of a parameter or a result of a function.
type ValueType byte

// The value types a host call takes and returns.
const (
	I32 ValueType = 0x7f
	I64 ValueType = 0x7e
)

// Import is a function a module imports from env: its name and type.
type Import struct {
	Name    string
	Params  []ValueType
	Results []ValueType
}

// GrowUntilRefused is the body of a handle that asks for memory, a mebibyte
// at a time, until it is refused, and then does what then follows.
func GrowUntilRefused(then ...byte) []byte {
	body := []byte{
		0x03, 0x40, // loop
		0x41, 0x10, //   i32.const 16 (pages: 1 MiB)
		0x40, 0x00, //   memory.grow
		0x41, 0x7f, //   i32.const -1
		0x47,       //   i32.ne
		0x0d, 0x00, //   br_if 0: granted, ask again
		0x0b, // end
	}
	return append(body, then...)
}

// Trap is the instruction a module's allocator ends in when it is out of
// memory: unreachable.
var Trap = []byte{0x00}

// ReturnEmpty makes handle answer with nothing, which the runtime takes as
// an empty 200.
var ReturnEmpty = []byte{0x42, 0x00} // i64.const 0

// I32Const is the instruction that pushes v: i32.const.
func I32Const(v int32) []byte { return append([]byte{0x41}, sleb(int64(v))...) }

// I64Const is the instruction that pushes v: i64.const.
func I64Const(v int64) []byte { return append([]byte{0x42}, sleb(v)...) }

// Call is the instruction that calls function fn: an import, by its index in
// Imports.
func Call(fn int) []byte { return append([]byte{0x10}, uleb(fn)...) }

// Answer is the body that makes handle answer the length bytes of its
// memory from ptr, packed as the runtime reads them.
func Answer(ptr, length uint32) []byte {
	return I64Const(int64(ptr)<<32 | int64(length))
}

// Keep is the body that calls import fn with args, instructions that push
// its arguments, and keeps what it returns at addr as a little-endian i64:
// an i32 sign-extended, an i64 as it is, and 0 for a function that returns
// nothing.
func (m Module) Keep(addr int32, fn int, args ...[]byte) []byte {
	body := I32Const(addr)
	for _, arg := range args {
		body = append(body, arg...)
	}
	body = append(body, Call(fn)...)
	results := m.Imports[fn].Results
	switch {
	case len(results) == 0:
		body = append(body, I64Const(0)...)
	case results[0] == I32:
		body = append(body, 0xac) // i64.extend_i32_s
	}
	return append(body, 0x37, 0x03, 0x00) // i64.store align=8 offset=0
}

// Build assembles the module.
func (m Module) Build() []byte {
	var out bytes.Buffer
	out.WriteString("\x00asm\x01\x00\x00\x00")

	// Types: 0 = (i32) -> i32, 1 = (i32, i32) -> i64, then one per import.
	var types bytes.Buffer
	types.Write(uleb(2 + len(m.Imports)))
	types.Write([]byte{
		0x60, 0x01, 0x7f, 0x01, 0x7f,
		0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
	})
	for _, imp := range m.Imports {
		types.WriteByte(0x60)
		vector(&types, imp.Params)
		vector(&types, imp.Results)
	}
	section(&out, 0x01, types.Bytes())
	// Imports: functions of env, the type of import i being 2+i.
	if len(m.Imports) > 0 {
		var imports bytes.Buffer
		imports.Write(uleb(len(m.Imports)))
		for i, imp := range m.Imports {
			name(&imports, "env")
			name(&imports, imp.Name)
			imports.WriteByte(0x00)
			imports.Write(uleb(2 + i))
		}
		section(&out, 0x02, imports.Bytes())
	}
	// Functions: cs_alloc has type 0, handle type 1, then the fillers, of
	// type 0. They follow the imports.
	functions := append(uleb(2+m.Fillers), 0x00, 0x01)
	section(&out, 0x03, append(functions, bytes.Repeat([]byte{0x00}, m.Fillers)...))
	// Memory: one, with a minimum and no maximum.
	section(&out, 0x05, append([]byte{0x01, 0x00}, uleb(int(max(1, m.MinPages)))...))
	// Globals: the next block cs_alloc hands out, a mutable i32.
	section(&out, 0x06, append(append([]byte{0x01, 0x7f, 0x01}, I32Const(AllocBase)...), 0x0b))
	// Exports.
	var exports bytes.Buffer
	exports.WriteByte(0x03)
	export(&exports, "memory", 0x02, 0)
	export(&exports, "cs_alloc", 0x00, len(m.Imports))
	export(&exports, "handle", 0x00, len(m.Imports)+1)
	section(&out, 0x07, exports.Bytes())
	// Code.
	var code bytes.Buffer
	code.Write(uleb(2 + m.Fillers))
	alloc := m.Alloc
	if alloc == nil {
		alloc = BumpAlloc()
	}
	function(&code, alloc)
	function(&code, m.Handle)
	for i := range m.Fillers {
		function(&code, filler(i))
	}
	section(&out, 0x0a, code.Bytes())
	// Data: one segment at address 0.
	if len(m.Data) > 0 {
		var data bytes.Buffer
		data.WriteByte(0x01)
		data.WriteByte(0x00) // active, memory 0
		data.Write(I32Const(0))
		data.WriteByte(0x0b)
		data.Write(uleb(len(m.Data)))
		data.Write(m.Data)
		section(&out, 0x0b, data.Bytes())
	}
	return out.Bytes()
}

// filler is the body of filler function i: arithmetic on its argument, which
// it returns.
func filler(i int) []byte {
	body := []byte{0x20, 0x00} // local.get 0
	for k := range 24 {
		// A few thousand fillers at most: far below 2^31.
		body = append(body, I32Const(int32(i*31+k))...) //nolint:gosec // G115: see above
		// i32.add; local.get 0; i32.mul
		body = append(body, 0x6a, 0x20, 0x00, 0x6c)
	}
	return body
}

// BumpAlloc is the body of the cs_alloc(size) of a module that has no other:
// it returns the next block and moves the next one past size bytes, rounded
// up to 8.
func BumpAlloc() []byte {
	return []byte{
		0x23, 0x00, // global.get 0: the block it returns
		0x23, 0x00, // global.get 0
		0x20, 0x00, // local.get 0: size
		0x6a,       // i32.add
		0x41, 0x07, // i32.const 7
		0x6a,       // i32.add
		0x41, 0x78, // i32.const -8
		0x71,       // i32.and
		0x24, 0x00, // global.set 0
	}
}

// Above is the start of a body of cs_alloc that does then, instructions that
// leave nothing on the stack or return, for a block of more than size
// bytes.
func Above(size int32, then ...byte) []byte {
	body := []byte{0x20, 0x00} // local.get 0
	body = append(body, I32Const(size)...)
	body = append(body, 0x4b, 0x04, 0x40) // i32.gt_u; if
	body = append(body, then...)
	return append(body, 0x0b) // end
}

// Return is the instruction that ends a function with what is on the stack.
var Return = []byte{0x0f}

// LE64 reads the little-endian i64 at addr of a module's memory, as Keep
// stores it.
func LE64(memory []byte, addr int32) int64 {
	var v int64
	if _, err := binary.Decode(memory[addr:], binary.LittleEndian, &v); err != nil {
		panic(err)
	}
	return v
}

func section(out *bytes.Buffer, id byte, body []byte) {
	out.WriteByte(id)
	out.Write(uleb(len(body)))
	out.Write(body)
}

func vector(out *bytes.Buffer, types []ValueType) {
	out.Write(uleb(len(types)))
	for _, t := range types {
		out.WriteByte(byte(t))
	}
}

func name(out *bytes.Buffer, s string) {
	out.Write(uleb(len(s)))
	out.WriteString(s)
}

func export(out *bytes.Buffer, n string, kind byte, index int) {
	name(out, n)
	out.WriteByte(kind)
	out.Write(uleb(index))
}

func function(out *bytes.Buffer, body []byte) {
	// No locals, the body, end.
	out.Write(uleb(len(body) + 2))
	out.WriteByte(0x00)
	out.Write(body)
	out.WriteByte(0x0b)
}

// uleb encodes v, which is never negative, as an unsigned LEB128 number.
func uleb(v int) []byte {
	var out []byte
	for {
		b := byte(v & 0x7f)
		v >>= 7
		if v != 0 {
			out = append(out, b|0x80)
			continue
		}
		return append(out, b)
	}
}

// sleb encodes v as a signed LEB128 number.
func sleb(v int64) []byte {
	var out []byte
	for {
		b := byte(v & 0x7f)
		v >>= 7
		if (v == 0 && b&0x40 == 0) || (v == -1 && b&0x40 != 0) {
			return append(out, b)
		}
		out = append(out, b|0x80)
	}
}
