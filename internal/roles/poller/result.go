package poller

import (
	"context"
	"encoding/base64"
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
)

// awaitResult runs the function of one activity and reports its outcome to
// Cadence. It always releases the activity's slot: an invocation that could
// not run is failed, which Cadence retries by its own policy.
func (p *poller) awaitResult(ctx context.Context, inv domain.InvocationRequest) {
	// The activity was accepted, so removing its binding does not abandon it.
	ctx = context.WithoutCancel(ctx)
	res, err := p.invoker.Invoke(ctx, inv)
	if err != nil {
		p.logger.Warn(ctx, "activation "+inv.ActivationID+" did not run: "+err.Error())
		res = domain.InvocationResult{Status: "error", Error: &domain.InvocationError{Type: "InvokeFailed", Message: err.Error()}}
	}
	res.ActivationID = inv.ActivationID
	if err := p.completeActivity(ctx, res); err != nil {
		p.logger.Warn(ctx, "cadence did not accept the result of activation "+inv.ActivationID+": "+err.Error())
	}
}

// completeActivity reports a result to Cadence and forgets the activity. A
// result of an activity the poller does not track is dropped.
func (p *poller) completeActivity(ctx context.Context, res domain.InvocationResult) error {
	info, ok := p.activities.take(res.ActivationID)
	if !ok {
		return nil
	}
	defer releaseSlot(info.Semaphore)

	// Persist the terminal result so a subsequent Cadence redelivery
	// of the same task_token short-circuits to the cached completion
	// (see startActivity's dedup check).
	cached, _ := json.Marshal(cadenceCachedResult{Status: res.Status, Result: res.Result, Err: res.Error})
	errMsg := ""
	if res.Error != nil {
		errMsg = res.Error.Message
	}
	_ = p.idemStore.Commit(ctx, info.TaskHash, info.TaskHash, cached, errMsg)

	if res.Status == "success" {
		return p.respondCompleted(ctx, info, res.Result)
	}
	return p.respondFailed(ctx, info.TaskToken, res.Status, res.Error)
}

// respondCompleted completes an activity with the function's response,
// encoded with the binding's output codec. A response the codec cannot
// encode fails the activity instead.
func (p *poller) respondCompleted(ctx context.Context, info taskInfo, response *domain.FunctionResponse) error {
	payload, encErr := encodeActivityPayload(info.OutputCodec, response)
	if encErr != nil {
		p.logger.Warn(ctx, "codec encode failed: "+encErr.Error())
		if err := p.client.RespondActivityFailed(ctx, info.TaskToken, "codec_encode_failed", []byte(encErr.Error())); err != nil {
			return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond failed", err)
		}
		return nil
	}
	encoded := []byte(base64.StdEncoding.EncodeToString(payload))
	if err := p.client.RespondActivityCompleted(ctx, info.TaskToken, encoded); err != nil {
		return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond completed", err)
	}
	return nil
}

// respondFailed fails an activity with the reason "timeout" or "error". Error
// details stay JSON regardless of the binding's output codec: workflow
// consumers expect a stable structured error envelope, not a binary payload
// they may not be able to parse.
func (p *poller) respondFailed(ctx context.Context, taskToken, status string, failure *domain.InvocationError) error {
	if err := p.client.RespondActivityFailed(ctx, taskToken, failureReason(status), encodeFailure(failure)); err != nil {
		return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond failed", err)
	}
	return nil
}

// failureReason is the reason an activity whose function ended with status
// is failed with.
func failureReason(status string) string {
	if status == "timeout" {
		return "timeout"
	}
	return "error"
}

// encodeFailure returns the details of a failed activity: the invocation's
// error as JSON, in base64.
func encodeFailure(failure *domain.InvocationError) []byte {
	details, _ := json.Marshal(failure)
	return []byte(base64.StdEncoding.EncodeToString(details))
}

// cadenceCachedResult is the payload stored in the dedup store after a
// Cadence activity completes. A retried delivery reads this back and
// responds to Cadence with the prior result instead of re-running the
// function — see startActivity.
type cadenceCachedResult struct {
	Status string                   `json:"status"`
	Result *domain.FunctionResponse `json:"result,omitempty"`
	Err    *domain.InvocationError  `json:"error,omitempty"`
}

// replayCadenceResult sends a cached completion back to Cadence using the
// supplied task token. It mirrors the logic in completeActivity but pulls the
// status/result/error from the idempotency record persisted on the original
// activation's success.
func (p *poller) replayCadenceResult(ctx context.Context, taskToken string, rec idempotency.Record) {
	var cached cadenceCachedResult
	if err := json.Unmarshal(rec.Result, &cached); err != nil {
		// If the cached payload is corrupt, fail closed: tell Cadence the
		// activity failed so the workflow can decide whether to retry.
		_ = p.client.RespondActivityFailed(ctx, taskToken, "dedup_cache_corrupt", []byte(err.Error()))
		return
	}
	if cached.Status == "success" {
		payload, _ := json.Marshal(cached.Result)
		encoded := []byte(base64.StdEncoding.EncodeToString(payload))
		_ = p.client.RespondActivityCompleted(ctx, taskToken, encoded)
		return
	}
	_ = p.client.RespondActivityFailed(ctx, taskToken, failureReason(cached.Status), encodeFailure(cached.Err))
}
