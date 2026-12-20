package poller

import (
	"context"
	"encoding/base64"
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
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
