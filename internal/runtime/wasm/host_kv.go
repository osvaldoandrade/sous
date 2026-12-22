package wasm

import (
	"context"
	"fmt"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// kvGet implements cs.kv.get as the first version of the ABI does. Reads
// the key from guest memory, asks the host for it, and writes the stored
// value back into a fresh guest allocation. Returns 0 when the key is
// missing or when the capability gate denies the call; such guests take 0
// as "absent or denied" and recover, and cs_last_error tells them which. A
// failure of the storage ends the invocation instead: taken for a missing
// key, it could make the guest overwrite what it failed to read.
// cs_kv_get2 returns the failure instead.
func (b *hostBridge) kvGet(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr := api.DecodeU32(stack[0])
	keyLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	key, err := readArg(mem, "the key", keyPtr, keyLen)
	if err != nil {
		b.failed(err, cserrors.CSValidationFailed)
		return
	}
	callCtx := b.withCallContext(ctx)
	value, found, err := b.host.KVGet(callCtx, string(key))
	if denied(err) {
		b.failed(err, cserrors.CSStorageReadFailed)
		return
	}
	if err != nil {
		panic(fmt.Errorf("cs_kv_get: %w", err)) // wazero returns it as the error of the call
	}
	if !found {
		return
	}
	packed, err := WriteToGuest(callCtx, b.alloc(), mem, []byte(value))
	if err != nil {
		endIfFailed(err)
		b.failed(err, cserrors.CSValidationFailed)
		return
	}
	stack[0] = packed
}

// kvGet2 implements cs.kv.get with a status: cs_kv_get2(key_ptr, key_len,
// out). StatusOK writes the stored bytes to the buffer at out; StatusNone
// says the key has no value. A failure of the storage is a status, as any
// other failure.
func (b *hostBridge) kvGet2(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr, keyLen, out := api.DecodeU32(stack[0]), api.DecodeU32(stack[1]), api.DecodeU32(stack[2])
	stack[0] = status(b.kvGet2Call(ctx, mod.Memory(), keyPtr, keyLen, out))
}

func (b *hostBridge) kvGet2Call(ctx context.Context, mem api.Memory, keyPtr, keyLen, out uint32) int32 {
	if err := openResult(mem, out); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	key, err := readArg(mem, "the key", keyPtr, keyLen)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	callCtx := b.withCallContext(ctx)
	value, found, err := b.host.KVGet(callCtx, string(key))
	if err != nil {
		return b.failed(err, cserrors.CSStorageReadFailed)
	}
	if !found {
		return StatusNone
	}
	if err := b.give(callCtx, mem, out, []byte(value)); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	return StatusOK
}

// kvSet implements cs.kv.set. Stores the value bytes, as the guest wrote
// them, under key with an optional TTL.
func (b *hostBridge) kvSet(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr := api.DecodeU32(stack[0])
	keyLen := api.DecodeU32(stack[1])
	valPtr := api.DecodeU32(stack[2])
	valLen := api.DecodeU32(stack[3])
	ttl := api.DecodeI32(stack[4])

	mem := mod.Memory()
	key, err := readArg(mem, "the key", keyPtr, keyLen)
	if err != nil {
		stack[0] = status(b.failed(err, cserrors.CSValidationFailed))
		return
	}
	value, err := readArg(mem, "the value", valPtr, valLen)
	if err != nil {
		stack[0] = status(b.failed(err, cserrors.CSValidationFailed))
		return
	}
	if err := b.host.KVSet(b.withCallContext(ctx), string(key), string(value), int(ttl)); err != nil {
		stack[0] = status(b.failed(err, cserrors.CSStorageWriteFailed))
		return
	}
	stack[0] = status(StatusOK)
}

// kvDel implements cs.kv.del.
func (b *hostBridge) kvDel(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr := api.DecodeU32(stack[0])
	keyLen := api.DecodeU32(stack[1])

	mem := mod.Memory()
	key, err := readArg(mem, "the key", keyPtr, keyLen)
	if err != nil {
		stack[0] = status(b.failed(err, cserrors.CSValidationFailed))
		return
	}
	if err := b.host.KVDel(b.withCallContext(ctx), string(key)); err != nil {
		stack[0] = status(b.failed(err, cserrors.CSStorageWriteFailed))
		return
	}
	stack[0] = status(StatusOK)
}
