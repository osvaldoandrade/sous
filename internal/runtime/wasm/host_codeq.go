package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// codeqPublish implements cs.codeq.publish. The payload bytes are
// passed through as a JSON-encoded value when possible; on failure
// the bytes are forwarded as a plain string so guests written in
// languages without a native JSON encoder still get something
// readable on the wire.
func (b *hostBridge) codeqPublish(ctx context.Context, mod api.Module, stack []uint64) {
	topicPtr := api.DecodeU32(stack[0])
	topicLen := api.DecodeU32(stack[1])
	payloadPtr := api.DecodeU32(stack[2])
	payloadLen := api.DecodeU32(stack[3])

	mem := mod.Memory()
	topic, err := readArg(mem, "the topic", topicPtr, topicLen)
	if err != nil {
		stack[0] = status(b.failed(err, cserrors.CSValidationFailed))
		return
	}
	payload, err := readArg(mem, "the payload", payloadPtr, payloadLen)
	if err != nil {
		stack[0] = status(b.failed(err, cserrors.CSValidationFailed))
		return
	}

	var decoded any
	if len(payload) > 0 && json.Unmarshal(payload, &decoded) != nil {
		decoded = string(payload)
	}
	if err := b.host.Publish(b.withCallContext(ctx), string(topic), decoded); err != nil {
		stack[0] = status(b.failed(err, cserrors.CSCodeQPublishFailed))
		return
	}
	stack[0] = status(StatusOK)
}
