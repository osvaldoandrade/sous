package wasm

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/tetratelabs/wazero/api"
)

// cadenceHeartbeat implements cs.cadence.heartbeat:
// cs_cadence_heartbeat(details_ptr, details_len) records the details, any
// JSON value, as the progress of the Cadence activity the invocation runs,
// by the token of its task, as the heartbeat of a cs-js and of a cs-python
// function does. No bytes, and the JSON null, record no details. The invoker
// bounds how many heartbeats of an activity go to Cadence a second: one that
// comes sooner returns at once, with what the last one sent was answered.
//
// It returns:
//
//   - StatusOK: the heartbeat is recorded, and the workflow has not asked to
//     cancel the activity.
//   - StatusErrCanceled: the workflow asked to cancel the activity
//     (CS_CADENCE_CANCELED), and every heartbeat from then on says so. A
//     module cleans up and ends with cs_fail_last, which ends the
//     invocation as canceled, as a cs-js function ends that does not catch
//     the error of its heartbeat. A module that answers instead completes
//     the activity.
//   - StatusErrCapDenied: the invocation is no Cadence activity
//     (CS_RUNTIME_CAPABILITY_DENIED).
//   - StatusErrInvalidArg: the details are out of the memory of the module,
//     or are not JSON (CS_VALIDATION_FAILED). Nothing was recorded.
//   - StatusErrHostFailure: Cadence could not be told
//     (CS_CADENCE_HEARTBEAT_FAILED), which calling again may change.
//
// A negative status leaves its failure for cs_last_error, as every call does.
func (b *hostBridge) cadenceHeartbeat(ctx context.Context, mod api.Module, stack []uint64) {
	detailsPtr, detailsLen := api.DecodeU32(stack[0]), api.DecodeU32(stack[1])
	stack[0] = status(b.cadenceHeartbeatCall(ctx, mod.Memory(), detailsPtr, detailsLen))
}

func (b *hostBridge) cadenceHeartbeatCall(ctx context.Context, mem api.Memory, detailsPtr, detailsLen uint32) int32 {
	raw, err := readArg(mem, "the JSON of the details", detailsPtr, detailsLen)
	if err != nil {
		return b.failed(err)
	}
	details, err := heartbeatDetails(raw)
	if err != nil {
		return b.failed(err)
	}
	if err := b.host.Heartbeat(b.withCallContext(ctx), details); err != nil {
		return b.failed(err)
	}
	return StatusOK
}

// heartbeatDetails are the details of a heartbeat as the host records them,
// from the bytes the module passed: none for no bytes, and otherwise the JSON
// value the bytes are, with its numbers as the module wrote them. The host
// then records it as it records the details of every runtime. Bytes that are
// not one JSON value are an argument the host cannot take.
func heartbeatDetails(raw []byte) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var details any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if !json.Valid(raw) || dec.Decode(&details) != nil {
		return nil, invalid("the details of the heartbeat are not JSON")
	}
	return details, nil
}
