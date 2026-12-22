package wasm

import (
	"errors"
	"sync/atomic"

	"github.com/tetratelabs/wazero/experimental"
)

// runtimeOverheadBytes is what the process that runs a module may take
// besides the module's own memory: the compiled code and the bookkeeping of
// the runtime. It is far above what a module of the largest bundle needs,
// and bounds the process all the same.
const runtimeOverheadBytes = 256 << 20

// errMemoryLimit is the failure of a module that declares more memory than
// it may have.
var errMemoryLimit = errors.New("the module declares more memory than the function may use")

// memoryLimiter gives a module its memory, and no more than limit bytes of
// it. A module that asks for more is refused, as the WebAssembly
// specification lets a host do: memory.grow answers -1, and what the module
// does then is up to its code. exceeded remembers that it happened, so that a
// module that fails after it fails by name.
type memoryLimiter struct {
	limit    uint64
	exceeded atomic.Bool
}

// newMemoryLimiter gives a module at most memoryMB mebibytes.
func newMemoryLimiter(memoryMB int) *memoryLimiter {
	if memoryMB < 0 {
		memoryMB = 0
	}
	return &memoryLimiter{limit: uint64(memoryMB) << 20}
}

// Allocate implements experimental.MemoryAllocator.
func (l *memoryLimiter) Allocate(capacity, _ uint64) experimental.LinearMemory {
	return &limitedMemory{owner: l, buf: make([]byte, 0, min(capacity, l.limit))}
}

type limitedMemory struct {
	owner *memoryLimiter
	buf   []byte
}

// Reallocate implements experimental.LinearMemory. A module's memory only
// grows, and the bytes it grows into have never been written, so they are
// zero.
func (m *limitedMemory) Reallocate(size uint64) []byte {
	if size > m.owner.limit {
		m.owner.exceeded.Store(true)
		return nil
	}
	if size <= uint64(cap(m.buf)) {
		m.buf = m.buf[:size]
		return m.buf
	}
	// Growing by doubling spares a module that grows a page at a time from
	// being copied each time. Never beyond the limit.
	capacity := max(size, min(2*uint64(cap(m.buf)), m.owner.limit))
	next := make([]byte, size, capacity)
	copy(next, m.buf)
	m.buf = next
	return m.buf
}

// Free implements experimental.LinearMemory.
func (m *limitedMemory) Free() { m.buf = nil }
