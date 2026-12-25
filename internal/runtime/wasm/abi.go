// Package wasm implements the cs-wasm runtime adapter. It executes a
// publisher-provided WebAssembly module in a sandboxed wazero runtime
// and exposes a tightly scoped host ABI that mirrors the cs.* surface
// available to cs-js functions. spec/wasm/cs_host.h declares the whole ABI
// in C, with the helpers cs_pack, cs_packed_ptr, cs_packed_len and
// cs_buf_ptr, and the tests of this package keep the two in step.
//
// # Host ABI overview
//
// Every host call passes data across the wasm/host boundary as bytes
// resident in the guest's linear memory. Strings and JSON values use
// UTF-8 encoding. The conventions:
//
//  1. An argument that is bytes is a pair of u32 arguments, (ptr, len):
//     the host reads len bytes starting at ptr. A call returns an i32
//     status: StatusOK, StatusNone when it succeeded with nothing to
//     answer, or one of the negative StatusErr* constants below. A call
//     that fails keeps its failure for cs_last_error, which answers it as
//     the error model of the host contract. Host errors never panic into
//     the guest; the guest must inspect the status code.
//
//  2. A call that answers bytes takes one more argument, the address of a
//     buffer descriptor (cs_buf: two little-endian u32, the address of the
//     bytes and their length), checked before the call does anything. On
//     StatusOK the host has asked the guest's cs_alloc for room, copied
//     the bytes there and written the descriptor; the bytes are the
//     guest's to free. On any other status the descriptor is {0, 0}.
//
//  3. cs_kv_get and cs_http_fetch, imports of the first version of the
//     ABI, answer bytes as an i64 that packs a (ptr, len) pair instead:
//     the high 32 bits are the pointer, the low 32 bits are the length,
//     and 0 means nothing, a refusal or a failure. They stay as they are
//     for the modules built against them; cs_kv_get2 and cs_http_fetch2
//     are the same calls with a status. When cs_kv_get cannot reach the
//     storage, the invocation ends with an error.
//
// The guest module must export the following symbols so the host can
// hand it bytes for input and read bytes back out:
//
//   - memory                          // wasm linear memory (required)
//   - cs_alloc(size: u32) -> u32      // returns a guest-owned pointer
//   - cs_free(ptr: u32, size: u32)    // optional, called when set
//   - handle(req_ptr: u32, req_len: u32) -> u64  // entry point
//
// The optional cs_free hook lets the guest reclaim the response buffer
// after the host has consumed it; modules without it leak the pointer
// for the duration of the invocation (which is fine because the whole
// runtime is torn down after Execute returns).
//
// # Status codes
//
// Negative i32 values surface typed runtime errors back to the guest.
// They classify the cserrors codes a call fails with, which cs_last_error
// answers in full, as cs-js throws them.
package wasm

import (
	"context"
	"fmt"
	"math"

	"github.com/tetratelabs/wazero/api"
)

// The statuses a host call returns. A negative status is a failure, which
// cs_last_error answers in full.
const (
	// StatusOK: the call succeeded.
	StatusOK int32 = 0
	// StatusNone: the call succeeded with nothing to answer: the key has no
	// value, the version has no such secret, the condition of cs_kv_set_if
	// did not hold and nothing was written, a workflow answered a query or
	// completed with nothing, or no call failed yet.
	StatusNone int32 = 1
	// StatusErrInvalidArg: an argument the host cannot take: bytes out of
	// the memory of the module, a result the module has no room for, or
	// CS_VALIDATION_FAILED.
	StatusErrInvalidArg int32 = -1
	// StatusErrCapDenied: the call was refused: CS_RUNTIME_CAPABILITY_DENIED
	// or CS_EGRESS_DENIED.
	StatusErrCapDenied int32 = -2
	// StatusErrHostFailure: anything else the call failed with, such as a
	// failure of the storage or of codeQ.
	StatusErrHostFailure int32 = -3
	// StatusErrCanceled: the workflow asked to cancel the Cadence activity
	// the invocation runs, CS_CADENCE_CANCELED, which cs_cadence_heartbeat
	// alone answers. It is no failure of the platform: the module is asked
	// to stop.
	StatusErrCanceled int32 = -4
)

// The levels of cs_log_write. Any other level is LevelInfo.
const (
	LevelInfo  int32 = 0
	LevelWarn  int32 = 1
	LevelError int32 = 2
)

// The conditions of cs_kv_set_if.
const (
	// CondAbsent writes only where the key has no value.
	CondAbsent int32 = 0
	// CondEquals writes only where the key holds a value equal, compared as
	// JSON, to the expected one.
	CondEquals int32 = 1
)

// namedConstants are the constants of the ABI besides the statuses, by the
// names spec/wasm/cs_host.h gives them.
func namedConstants() map[string]int32 {
	return map[string]int32{
		"CS_LOG_INFO":     LevelInfo,
		"CS_LOG_WARN":     LevelWarn,
		"CS_LOG_ERROR":    LevelError,
		"CS_KV_IF_ABSENT": CondAbsent,
		"CS_KV_IF_EQUALS": CondEquals,
	}
}

// Statuses are the statuses of the ABI by the names spec/wasm/cs_host.h
// gives them.
func Statuses() map[string]int32 {
	return map[string]int32{
		"CS_OK":               StatusOK,
		"CS_NONE":             StatusNone,
		"CS_ERR_INVALID_ARG":  StatusErrInvalidArg,
		"CS_ERR_CAP_DENIED":   StatusErrCapDenied,
		"CS_ERR_HOST_FAILURE": StatusErrHostFailure,
		"CS_ERR_CANCELED":     StatusErrCanceled,
	}
}

// PackPtrLen packs a (ptr, len) pair into a single i64 the way the
// guest <-> host ABI expects: high 32 bits are the pointer, low 32
// bits are the length. A zero result signals "no payload".
func PackPtrLen(ptr, length uint32) uint64 {
	return (uint64(ptr) << 32) | uint64(length)
}

// UnpackPtrLen is the inverse of PackPtrLen.
func UnpackPtrLen(packed uint64) (ptr, length uint32) {
	return uint32(packed >> 32), uint32(packed & 0xFFFFFFFF)
}

// ReadMemory copies len bytes from the guest memory starting at ptr
// into a freshly allocated host buffer. It returns an error when the
// requested range is out of bounds (a malicious or buggy guest).
func ReadMemory(mem api.Memory, ptr, length uint32) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if mem == nil {
		return nil, fmt.Errorf("wasm: memory is nil")
	}
	buf, ok := mem.Read(ptr, length)
	if !ok {
		return nil, fmt.Errorf("wasm: read out of bounds ptr=%d len=%d mem=%d", ptr, length, mem.Size())
	}
	// Defensive copy so the host can hold onto the slice across guest
	// memory mutations (memory.grow can invalidate the underlying buffer).
	out := make([]byte, length)
	copy(out, buf)
	return out, nil
}

// ReadString is a thin wrapper around ReadMemory that returns a Go
// string. The string keeps no reference to the guest memory.
func ReadString(mem api.Memory, ptr, length uint32) (string, error) {
	b, err := ReadMemory(mem, ptr, length)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// WriteToGuest allocates a buffer inside the guest by calling cs_alloc,
// copies data into it, and returns the (ptr, len) pair packed via
// PackPtrLen. When data is empty the function returns 0 without
// invoking cs_alloc.
//
// alloc must be the guest's exported cs_alloc function. mem must be
// the same Memory the function uses. The host context is passed
// through to alloc.Call so a deadline on ctx is honoured.
func WriteToGuest(ctx context.Context, alloc api.Function, mem api.Memory, data []byte) (uint64, error) {
	size := len(data)
	if size == 0 {
		return 0, nil
	}
	if size > math.MaxUint32 {
		return 0, fmt.Errorf("wasm: payload too large: %d bytes", size)
	}
	length := uint32(size)
	if alloc == nil {
		return 0, fmt.Errorf("wasm: guest does not export cs_alloc")
	}
	if mem == nil {
		return 0, fmt.Errorf("wasm: memory is nil")
	}
	res, err := alloc.Call(ctx, api.EncodeU32(length))
	if err != nil {
		return 0, fmt.Errorf("wasm: cs_alloc failed: %w", err)
	}
	if len(res) == 0 {
		return 0, fmt.Errorf("wasm: cs_alloc returned no value")
	}
	ptr := api.DecodeU32(res[0])
	if ptr == 0 {
		return 0, fmt.Errorf("wasm: cs_alloc returned null pointer")
	}
	if ok := mem.Write(ptr, data); !ok {
		return 0, fmt.Errorf("wasm: write out of bounds ptr=%d len=%d mem=%d", ptr, size, mem.Size())
	}
	return PackPtrLen(ptr, length), nil
}

// EncodeStatusU32 packs an int32 status into a uint32 with two's
// complement representation. wazero's host-function plumbing surfaces
// i32 returns as u32; the guest reinterprets the value as i32.
func EncodeStatusU32(s int32) uint32 {
	return api.DecodeU32(api.EncodeI32(s))
}
