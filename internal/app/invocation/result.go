package invocation

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Validate refuses an invocation that does not say which activation and
// request it is, of which tenant, and what it runs.
func Validate(req domain.InvocationRequest) error {
	if req.ActivationID == "" || req.RequestID == "" || req.Tenant == "" || req.Namespace == "" || req.Ref.Function == "" {
		return cserrors.New(cserrors.CSValidationFailed, "an invocation needs an activation, a request, a tenant, a namespace and a function")
	}
	return nil
}

// Output is what a run of a function produced, as the invoker received it.
type Output struct {
	Status     string
	DurationMS int64
	Result     *domain.FunctionResponse
	Error      *domain.InvocationError
	Logs       []string
	// Truncated says that the runtime cut the result or the log at its
	// limits.
	Truncated bool
}

// Marked returns the output with a cut result marked where its caller looks:
// the header X-CS-Truncated: response.
func (o Output) Marked() Output {
	if o.Truncated {
		o.Result = markTruncated(o.Result)
	}
	return o
}

// markTruncated returns a copy of the response with the X-CS-Truncated
// header set. A nil response stays nil.
func markTruncated(result *domain.FunctionResponse) *domain.FunctionResponse {
	if result == nil {
		return nil
	}
	out := *result
	headers := make(map[string]string, len(out.Headers)+1)
	for k, v := range out.Headers {
		headers[k] = v
	}
	headers["X-CS-Truncated"] = "response"
	out.Headers = headers
	return &out
}

// Keep is what the sampling of an activation keeps on record once it ended.
type Keep struct {
	// Full keeps the result and the error.
	Full bool
	// Logs keeps the log.
	Logs bool
	// Reason is the decision stamped on the record.
	Reason string
}

// Running returns the record of an activation that starts running at
// startMS, of the version the request names.
func Running(req domain.InvocationRequest, startMS int64) domain.Activation {
	return domain.Activation{
		ActivationID:    req.ActivationID,
		Tenant:          req.Tenant,
		Namespace:       req.Namespace,
		Function:        req.Ref.Function,
		Ref:             req.Ref,
		Trigger:         req.Trigger,
		Status:          domain.ActivationRunning,
		StartMS:         startMS,
		RequestID:       req.RequestID,
		ResolvedVersion: req.Ref.Version,
	}
}

// Queued returns the record of an activation that waits on the queue since
// queuedMS, which stands as its start until it starts running.
func Queued(req domain.InvocationRequest, queuedMS int64) domain.Activation {
	rec := Running(req, queuedMS)
	rec.Status = domain.ActivationQueued
	return rec
}

// Abandoned returns the final state of a queued activation that will never
// run, because what it names is gone (err), at endMS: an error of the type
// CS_NOT_FOUND. Otherwise whoever waits for it would see it queued until it
// expires.
func Abandoned(queued domain.Activation, err error, endMS int64) domain.Activation {
	rec := queued
	rec.Status = "error"
	rec.EndMS = endMS
	rec.Error = &domain.InvocationError{Type: string(cserrors.CSNotFound), Message: err.Error()}
	return rec
}

// Finished returns the record of a running activation once its function
// ended at endMS, and the log to keep with it. A log the runtime cut ends
// with a line that says so.
func Finished(running domain.Activation, out Output, keep Keep, endMS int64) (domain.Activation, []string) {
	terminal := running
	terminal.Status = out.Status
	terminal.EndMS = endMS
	terminal.DurationMS = out.DurationMS
	terminal.SamplingDecision = keep.Reason
	if keep.Full {
		terminal.Error = out.Error
		terminal.Result = out.Result
		terminal.ResultTruncated = out.Truncated
	}
	if !keep.Logs {
		return terminal, nil
	}
	logs := out.Logs
	if out.Truncated && len(logs) > 0 {
		logs = append(logs, "[warn] "+string(cserrors.CSLogLimitExceeded))
	}
	return terminal, logs
}

// Answer is the outcome of a run, for its caller.
func Answer(req domain.InvocationRequest, out Output) domain.InvocationResult {
	return domain.InvocationResult{
		ActivationID: req.ActivationID,
		RequestID:    req.RequestID,
		Status:       out.Status,
		DurationMS:   out.DurationMS,
		Result:       out.Result,
		Error:        out.Error,
	}
}

// Stored is the outcome of an activation that already finished, for a
// caller that asks for it again.
func Stored(req domain.InvocationRequest, existing domain.Activation) domain.InvocationResult {
	return domain.InvocationResult{
		ActivationID: existing.ActivationID,
		RequestID:    req.RequestID,
		Status:       existing.Status,
		DurationMS:   existing.DurationMS,
		Result:       existing.Result,
		Error:        existing.Error,
	}
}

// ActivationReader reads the record of an activation.
type ActivationReader interface {
	GetActivation(ctx context.Context, tenant, activationID string) (domain.Activation, error)
}

// Lineage stamps on the record of an activation the activation that started
// it and the root of their tree. The parent is the one the trigger names
// under parent_activation_id, which the gateway sets from the header
// X-CS-Parent-Activation, and the invoker for a function that another called
// (TriggerInvoke); an activation without one is a root, its own. A child
// shares the root of its parent: the one a TriggerInvoke names, whose
// parent's record may not be written yet, or else the one of the parent's
// record, read on a best-effort basis. A parent that cannot be read, or has
// expired, counts as its own root.
func Lineage(ctx context.Context, store ActivationReader, rec *domain.Activation) {
	parent := ParentOf(rec.Trigger)
	if parent == "" {
		rec.RootActivationID = rec.ActivationID
		return
	}
	rec.ParentActivationID = parent
	if root, _ := rec.Trigger.Source[SourceRoot].(string); rec.Trigger.Type == domain.TriggerInvoke && strings.TrimSpace(root) != "" {
		rec.RootActivationID = strings.TrimSpace(root)
		return
	}
	rec.RootActivationID = parent
	if parentRec, err := store.GetActivation(ctx, rec.Tenant, parent); err == nil {
		rec.RootActivationID = parentRec.ActivationID
		if parentRec.RootActivationID != "" {
			rec.RootActivationID = parentRec.RootActivationID
		}
	}
}

// ParentOf returns the activation that a trigger says started it, or "".
func ParentOf(t domain.Trigger) string {
	if t.Source == nil {
		return ""
	}
	v, _ := t.Source["parent_activation_id"].(string)
	return strings.TrimSpace(v)
}
