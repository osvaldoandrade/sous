package poller

import (
	"context"
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// awaitResult runs the function of one activity and reports its outcome to
// Cadence. It always releases the activity's slot: an invocation that could
// not run is failed, which Cadence retries by its own policy.
func (p *poller) awaitResult(ctx context.Context, inv domain.InvocationRequest) {
	// The activity was accepted, so removing its binding does not abandon it.
	ctx = context.WithoutCancel(ctx)
	if err := p.completeActivity(ctx, p.invoke(ctx, inv)); err != nil {
		p.logger.Warn(ctx, "cadence did not accept the result of activation "+inv.ActivationID+": "+err.Error())
	}
}

// invoke runs the function of an activity on the invoker and returns its
// outcome. An invocation that could not run is an outcome too: the error
// InvokeFailed.
func (p *poller) invoke(ctx context.Context, inv domain.InvocationRequest) domain.InvocationResult {
	res, err := p.invoker.Invoke(ctx, inv)
	if err != nil {
		p.logger.Warn(ctx, "activation "+inv.ActivationID+" did not run: "+err.Error())
		res = domain.InvocationResult{Status: "error", Error: &domain.InvocationError{Type: "InvokeFailed", Message: err.Error()}}
	}
	res.ActivationID = inv.ActivationID
	return res
}

// completeActivity reports a result to Cadence and forgets the delivery of
// the activity it ends, giving back its slot. A result of an activity the
// poller does not track is dropped, and so is a second delivery's.
func (p *poller) completeActivity(ctx context.Context, res domain.InvocationResult) error {
	info, answer, ok := p.activities.take(res.ActivationID)
	if !ok {
		return nil
	}
	defer releaseSlot(info.Semaphore)
	if !answer {
		// Another delivery of the same task answered it already.
		return nil
	}
	switch {
	case res.Status == "success":
		return p.respondCompleted(ctx, info, res.Result)
	case res.Error != nil && res.Error.Type == runtime.ErrorTypeActivityCanceled:
		return p.respondCanceled(ctx, info.TaskToken, res.Error)
	default:
		return p.respondFailed(ctx, info.TaskToken, res.Status, res.Error)
	}
}

// respondCanceled answers an activity whose function ended on the
// cancellation the workflow requested as canceled, with the invocation's
// error as JSON for details.
func (p *poller) respondCanceled(ctx context.Context, taskToken []byte, failure *domain.InvocationError) error {
	if err := p.client.RespondActivityCanceled(ctx, taskToken, encodeFailure(failure)); err != nil {
		return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond canceled", err)
	}
	return nil
}

// respondCompleted completes an activity with the function's response,
// encoded with the binding's output codec. A response the codec cannot
// encode fails the activity instead.
func (p *poller) respondCompleted(ctx context.Context, info taskInfo, response *domain.FunctionResponse) error {
	payload, encErr := encodeActivityPayload(info.OutputCodec, response)
	if encErr != nil {
		p.logger.Warn(ctx, "codec encode failed: "+encErr.Error())
		if err := p.client.RespondActivityFailed(ctx, info.TaskToken, reasonCodecEncode, []byte(encErr.Error())); err != nil {
			return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond failed", err)
		}
		return nil
	}
	if err := p.client.RespondActivityCompleted(ctx, info.TaskToken, payload); err != nil {
		return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond completed", err)
	}
	return nil
}

// respondFailed fails an activity with the reason "timeout" or "error". Error
// details stay JSON regardless of the binding's output codec: workflow
// consumers expect a stable structured error envelope, not a binary payload
// they may not be able to parse.
func (p *poller) respondFailed(ctx context.Context, taskToken []byte, status string, failure *domain.InvocationError) error {
	if err := p.client.RespondActivityFailed(ctx, taskToken, failureReason(status), encodeFailure(failure)); err != nil {
		return cserrors.Wrap(cserrors.CSCadenceRespFailed, "failed to respond failed", err)
	}
	return nil
}

// reasonCodecEncode is the reason an activity is failed with when the
// binding's output codec cannot encode the response of its function.
const reasonCodecEncode = "codec_encode_failed"

// failureReason is the reason an activity whose function ended with status
// is failed with.
func failureReason(status string) string {
	if status == "timeout" {
		return "timeout"
	}
	return "error"
}

// encodeFailure returns the details of a failed activity: the invocation's
// error as JSON.
func encodeFailure(failure *domain.InvocationError) []byte {
	details, _ := json.Marshal(failure)
	return details
}
