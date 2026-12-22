package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// envGet implements cs.env.get: cs_env_get(name_ptr, name_len, out). On
// StatusOK the value of the secret is in the buffer at out, {0, 0} for an
// empty one; StatusNone says the version has no secret of that name, so
// that a module tells a missing secret from an empty one, as cs-js does
// with null.
func (b *hostBridge) envGet(ctx context.Context, mod api.Module, stack []uint64) {
	namePtr, nameLen, out := api.DecodeU32(stack[0]), api.DecodeU32(stack[1]), api.DecodeU32(stack[2])
	stack[0] = status(b.envGetCall(ctx, mod.Memory(), namePtr, nameLen, out))
}

func (b *hostBridge) envGetCall(ctx context.Context, mem api.Memory, namePtr, nameLen, out uint32) int32 {
	if err := openResult(mem, out); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	name, err := readArg(mem, "the name", namePtr, nameLen)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	value, ok := b.host.EnvGet(string(name))
	if !ok {
		return StatusNone
	}
	if err := b.give(b.withCallContext(ctx), mem, out, []byte(value)); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	return StatusOK
}

// envList implements cs.env.list: cs_env_list(out) answers the names of the
// secrets of the version, sorted, as a JSON array, without their values.
func (b *hostBridge) envList(ctx context.Context, mod api.Module, stack []uint64) {
	stack[0] = status(b.envListCall(ctx, mod.Memory(), api.DecodeU32(stack[0])))
}

func (b *hostBridge) envListCall(ctx context.Context, mem api.Memory, out uint32) int32 {
	if err := openResult(mem, out); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	names, err := json.Marshal(b.host.EnvList())
	if err == nil {
		err = b.give(b.withCallContext(ctx), mem, out, names)
	}
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	return StatusOK
}
