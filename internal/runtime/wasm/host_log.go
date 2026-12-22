package wasm

import (
	"context"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
)

// logWrite implements cs.log.{info,warn,error}: the message, as text, is a
// line of the host's log. Level is LevelInfo, LevelWarn or LevelError, to
// keep the ABI numeric. Anything else is treated as info.
func (b *hostBridge) logWrite(_ context.Context, mod api.Module, stack []uint64) {
	level := levelName(api.DecodeI32(stack[0]))
	msgPtr := api.DecodeU32(stack[1])
	msgLen := api.DecodeU32(stack[2])

	msg, err := readArg(mod.Memory(), "the message", msgPtr, msgLen)
	if err != nil {
		stack[0] = status(b.failed(err, cserrors.CSValidationFailed))
		return
	}
	b.host.Log(level, string(msg))
	stack[0] = status(StatusOK)
}

func levelName(level int32) string {
	switch level {
	case LevelWarn:
		return rt.LogWarn
	case LevelError:
		return rt.LogError
	default:
		return rt.LogInfo
	}
}
