package wasm

import (
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"

	rt "github.com/osvaldoandrade/sous/internal/runtime"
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
	topic, err := ReadString(mem, topicPtr, topicLen)
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}
	if rt.IsReservedTopic(topic) || !b.codeqTopicAllowed(topic) {
		stack[0] = status(StatusErrCapDenied)
		return
	}
	payload, err := ReadMemory(mem, payloadPtr, payloadLen)
	if err != nil {
		stack[0] = status(StatusErrInvalidArg)
		return
	}

	var decoded any
	if len(payload) > 0 && json.Unmarshal(payload, &decoded) != nil {
		decoded = string(payload)
	}
	if err := b.codeq.Publish(b.withCallContext(ctx), b.tenant, topic, decoded); err != nil {
		stack[0] = status(StatusErrHostFailure)
		return
	}
	stack[0] = status(StatusOK)
}

// codeqTopicAllowed reports whether the manifest lets the module publish on
// topic, as it does a cs-js function (rt.TopicAllowed).
func (b *hostBridge) codeqTopicAllowed(topic string) bool {
	return rt.TopicAllowed(b.caps.CodeQ.PublishTopics, topic)
}
