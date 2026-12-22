package wasm

import (
	"context"
	"fmt"

	"github.com/tetratelabs/wazero/api"
)

// kvGet implements cs.kv.get. Reads the key from guest memory, asks the
// host for it, and writes the stored value back into a fresh guest
// allocation. Returns 0 when the key is missing or when the capability gate
// denies the call; v0.1 guests are expected to treat 0 as "absent or
// denied" and recover. A failure of the storage ends the invocation
// instead: taken for a missing key, it could make the guest overwrite what
// it failed to read.
func (b *hostBridge) kvGet(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr := api.DecodeU32(stack[0])
	keyLen := api.DecodeU32(stack[1])
	stack[0] = 0

	mem := mod.Memory()
	key, err := ReadString(mem, keyPtr, keyLen)
	if err != nil {
		return
	}
	callCtx := b.withCallContext(ctx)
	value, found, err := b.host.KVGet(callCtx, key)
	if denied(err) {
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
		return
	}
	stack[0] = packed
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
	key, err := ReadString(mem, keyPtr, keyLen)
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	value, err := ReadString(mem, valPtr, valLen)
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	if err := b.host.KVSet(b.withCallContext(ctx), key, value, int(ttl)); err != nil {
		stack[0] = status(statusOf(err))
		return
	}
	stack[0] = status(StatusOK)
}

// kvDel implements cs.kv.del.
func (b *hostBridge) kvDel(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr := api.DecodeU32(stack[0])
	keyLen := api.DecodeU32(stack[1])

	mem := mod.Memory()
	key, err := ReadString(mem, keyPtr, keyLen)
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	if err := b.host.KVDel(b.withCallContext(ctx), key); err != nil {
		stack[0] = status(statusOf(err))
		return
	}
	stack[0] = status(StatusOK)
}
