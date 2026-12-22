// Package wasmmod assembles small WebAssembly modules for tests of the
// cs-wasm runtime, so that no compiler is needed to run them.
//
// Every module exports "memory", "cs_alloc" and "handle", as the runtime
// expects of a function.
package wasmmod

import "bytes"

// Module describes a function module.
type Module struct {
	// MinPages is the memory the module declares, in pages of 64 KiB.
	MinPages uint32
	// Handle is the body of handle(ptr, len i32) i64, without its end.
	Handle []byte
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

// Build assembles the module.
func (m Module) Build() []byte {
	var out bytes.Buffer
	out.WriteString("\x00asm\x01\x00\x00\x00")

	// Types: 0 = (i32) -> i32, 1 = (i32, i32) -> i64.
	section(&out, 0x01, []byte{
		0x02,
		0x60, 0x01, 0x7f, 0x01, 0x7f,
		0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
	})
	// Functions: cs_alloc has type 0, handle type 1.
	section(&out, 0x03, []byte{0x02, 0x00, 0x01})
	// Memory: one, with a minimum and no maximum.
	section(&out, 0x05, append([]byte{0x01, 0x00}, uleb(int(max(1, m.MinPages)))...))
	// Exports.
	var exports bytes.Buffer
	exports.WriteByte(0x03)
	export(&exports, "memory", 0x02, 0)
	export(&exports, "cs_alloc", 0x00, 0)
	export(&exports, "handle", 0x00, 1)
	section(&out, 0x07, exports.Bytes())
	// Code.
	var code bytes.Buffer
	code.WriteByte(0x02)
	function(&code, []byte{0x41, 0x80, 0x20}) // cs_alloc: i32.const 4096
	function(&code, m.Handle)
	section(&out, 0x0a, code.Bytes())
	return out.Bytes()
}

func section(out *bytes.Buffer, id byte, body []byte) {
	out.WriteByte(id)
	out.Write(uleb(len(body)))
	out.Write(body)
}

func export(out *bytes.Buffer, name string, kind byte, index int) {
	out.Write(uleb(len(name)))
	out.WriteString(name)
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
