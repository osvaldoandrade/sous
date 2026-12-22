package wasm

import (
	"context"

	"github.com/tetratelabs/wazero/api"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// kvIncr implements cs.kv.incr: cs_kv_incr(key_ptr, key_len, by, ttl_seconds,
// sum) adds by, an i64, to the integer under the key, 0 when it has none,
// atomically, and on StatusOK writes the sum at sum as a little-endian i64.
// ttl_seconds, when positive, is how long a key it creates lives.
func (b *hostBridge) kvIncr(ctx context.Context, mod api.Module, stack []uint64) {
	keyPtr, keyLen := api.DecodeU32(stack[0]), api.DecodeU32(stack[1])
	by, ttl, sum := decodeI64(stack[2]), api.DecodeI32(stack[3]), api.DecodeU32(stack[4])
	stack[0] = status(b.kvIncrCall(ctx, mod.Memory(), keyPtr, keyLen, by, ttl, sum))
}

func (b *hostBridge) kvIncrCall(ctx context.Context, mem api.Memory, keyPtr, keyLen uint32, by int64, ttl int32, sum uint32) int32 {
	if err := openResult(mem, sum); err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	key, err := readArg(mem, "the key", keyPtr, keyLen)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	total, err := b.host.KVIncr(b.withCallContext(ctx), string(key), by, int(ttl))
	if err != nil {
		return b.failed(err, cserrors.CSStorageWriteFailed)
	}
	mem.WriteUint64Le(sum, api.EncodeI64(total))
	return StatusOK
}

// kvSetIf implements cs.kv.setIf: cs_kv_set_if(key_ptr, key_len, val_ptr,
// val_len, condition, expected_ptr, expected_len, ttl_seconds) stores the
// value under the key only where condition holds, atomically: CondAbsent,
// where the key has no value, or CondEquals, where it holds a value equal,
// compared as JSON, to the expected bytes, which CondAbsent does not read.
// It returns StatusOK when it wrote and StatusNone when the condition did
// not hold.
func (b *hostBridge) kvSetIf(ctx context.Context, mod api.Module, stack []uint64) {
	call := setIfCall{
		keyPtr: api.DecodeU32(stack[0]), keyLen: api.DecodeU32(stack[1]),
		valPtr: api.DecodeU32(stack[2]), valLen: api.DecodeU32(stack[3]),
		condition: api.DecodeI32(stack[4]),
		expPtr:    api.DecodeU32(stack[5]), expLen: api.DecodeU32(stack[6]),
		ttl: api.DecodeI32(stack[7]),
	}
	stack[0] = status(b.kvSetIfCall(ctx, mod.Memory(), call))
}

// setIfCall is the arguments of cs_kv_set_if.
type setIfCall struct {
	keyPtr, keyLen, valPtr, valLen uint32
	condition                      int32
	expPtr, expLen                 uint32
	ttl                            int32
}

func (b *hostBridge) kvSetIfCall(ctx context.Context, mem api.Memory, c setIfCall) int32 {
	key, err := readArg(mem, "the key", c.keyPtr, c.keyLen)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	value, err := readArg(mem, "the value", c.valPtr, c.valLen)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	cond, err := setIfCondition(mem, c)
	if err != nil {
		return b.failed(err, cserrors.CSValidationFailed)
	}
	written, err := b.host.KVSetIf(b.withCallContext(ctx), string(key), string(value), cond, int(c.ttl))
	if err != nil {
		return b.failed(err, cserrors.CSStorageWriteFailed)
	}
	if !written {
		return StatusNone
	}
	return StatusOK
}

// setIfCondition reads the condition of a call of cs_kv_set_if.
func setIfCondition(mem api.Memory, c setIfCall) (domain.KVCondition, error) {
	switch c.condition {
	case CondAbsent:
		return domain.KVCondition{Absent: true}, nil
	case CondEquals:
		expected, err := readArg(mem, "the expected value", c.expPtr, c.expLen)
		if err != nil {
			return domain.KVCondition{}, err
		}
		equals := string(expected)
		return domain.KVCondition{Equals: &equals}, nil
	default:
		return domain.KVCondition{}, invalid("the condition of cs_kv_set_if is %d, neither %d (absent) nor %d (equals)", c.condition, CondAbsent, CondEquals)
	}
}

// decodeI64 is the i64 argument v of a call, which wazero hands over as its
// bits.
func decodeI64(v uint64) int64 {
	return int64(v) //nolint:gosec // G115: the bits of an i64, two's complement
}
