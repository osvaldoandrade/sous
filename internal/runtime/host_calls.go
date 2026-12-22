package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// KVGet returns the value of key, the JSON text it was stored as, and
// whether the key has one. The manifest must grant the op get on a prefix of
// key.
func (h *Host) KVGet(ctx context.Context, key string) (string, bool, error) {
	if err := h.checkKV(domain.KVOpGet, key); err != nil {
		return "", false, err
	}
	value, err := h.kv.Get(ctx, key)
	if err != nil {
		return "", false, callFailure(err, cserrors.CSStorageReadFailed, "cs.kv.get")
	}
	return value, value != "", nil
}

// KVSet stores value, JSON text, under key, for ttlSeconds when that is
// positive and until it is deleted otherwise.
func (h *Host) KVSet(ctx context.Context, key, value string, ttlSeconds int) error {
	if err := h.checkKV(domain.KVOpSet, key); err != nil {
		return err
	}
	return callFailure(h.kv.Set(ctx, key, value, ttlSeconds), cserrors.CSStorageWriteFailed, "cs.kv.set")
}

// KVDel removes key. A key without a value is no failure.
func (h *Host) KVDel(ctx context.Context, key string) error {
	if err := h.checkKV(domain.KVOpDel, key); err != nil {
		return err
	}
	return callFailure(h.kv.Del(ctx, key), cserrors.CSStorageWriteFailed, "cs.kv.del")
}

// KVIncr adds delta to the integer under key, 0 when it has none, and returns
// the sum, atomically: of increments at once, each counts. ttlSeconds, when
// positive, is how long a key it creates lives; a key that has a value keeps
// its expiry. It fails with CS_VALIDATION_FAILED when the value is not a
// JSON integer or an integer passes domain.MaxKVInteger either way, and with
// CS_STORAGE_CAS_FAILED when the key kept changing until the storage gave
// up.
func (h *Host) KVIncr(ctx context.Context, key string, delta int64, ttlSeconds int) (int64, error) {
	if err := h.checkKV(domain.KVOpIncr, key); err != nil {
		return 0, err
	}
	// A delta out of range fails here, before the storage is reached.
	if _, err := domain.KVIncrement("", false, delta); err != nil {
		return 0, err
	}
	sum, err := h.kv.Incr(ctx, key, delta, ttlSeconds)
	return sum, callFailure(err, cserrors.CSStorageWriteFailed, "cs.kv.incr")
}

// KVSetIf stores value, JSON text, under key, for ttlSeconds when that is
// positive, only when cond holds of the key as it writes, and reports
// whether it wrote. It is atomic: of conditional writes at once, those whose
// condition holds at their turn write.
func (h *Host) KVSetIf(ctx context.Context, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error) {
	if err := h.checkKV(domain.KVOpSetIf, key); err != nil {
		return false, err
	}
	if err := cond.Validate(); err != nil {
		return false, err
	}
	written, err := h.kv.SetIf(ctx, key, value, cond, ttlSeconds)
	return written, callFailure(err, cserrors.CSStorageWriteFailed, "cs.kv.setIf")
}

// Publish publishes payload on topic, a topic of the tenant of the
// invocation that the manifest lists. The platform's own topics are refused
// before the list is read, so that no wildcard opens them.
func (h *Host) Publish(ctx context.Context, topic string, payload any) error {
	if IsReservedTopic(topic) {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic is reserved for the platform")
	}
	if !TopicAllowed(h.caps.CodeQ.PublishTopics, topic) {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "codeq topic not allowed")
	}
	return callFailure(h.services.CodeQ.Publish(ctx, h.request.Tenant, topic, payload), cserrors.CSCodeQPublishFailed, "cs.codeq.publish")
}

// ErrorTypeActivityCanceled is the error type of a Cadence activity whose
// function ended on the cancellation a heartbeat reported. The poller answers
// such an activity as canceled.
const ErrorTypeActivityCanceled = "ActivityCanceled"

// errActivityCanceled is what a heartbeat fails with once the workflow
// requested the cancellation of the activity.
var errActivityCanceled = &Error{
	Code: cserrors.CSCadenceCanceled,
	Type: ErrorTypeActivityCanceled,
	Err:  errors.New("the workflow requested the cancellation of this activity"),
}

// Heartbeat records details, as JSON, as the progress of the Cadence
// activity the invocation runs; nil records none. It fails outside a
// Cadence activity and when Cadence cannot be told, and fails with an Error
// of type ErrorTypeActivityCanceled once the workflow requested the
// activity's cancellation, so that a function that does not catch it ends
// as canceled.
func (h *Host) Heartbeat(ctx context.Context, details any) error {
	if h.request.Trigger.Type != "cadence" {
		return cserrors.New(cserrors.CSRuntimeCapDenied, "cadence heartbeat only for cadence trigger")
	}
	if len(h.request.CadenceTaskToken) == 0 {
		return cserrors.New(cserrors.CSCadenceHBFailed, "cadence heartbeat: the invocation has no task token")
	}
	if h.services.Cadence == nil {
		return cserrors.New(cserrors.CSCadenceHBFailed, "cadence heartbeat: this invoker does not reach Cadence (cs_cadence_poller.cadence.addr)")
	}
	var encoded []byte
	if details != nil {
		raw, err := json.Marshal(details)
		if err != nil {
			return cserrors.Wrap(cserrors.CSCadenceHBFailed, "cadence heartbeat: the details are not JSON", err)
		}
		encoded = raw
	}
	cancelRequested, err := h.services.Cadence.RecordActivityTaskHeartbeat(ctx, h.request.CadenceTaskToken, encoded)
	if err != nil {
		return cserrors.Wrap(cserrors.CSCadenceHBFailed, "failed to record cadence heartbeat", err)
	}
	if cancelRequested {
		return errActivityCanceled
	}
	return nil
}
