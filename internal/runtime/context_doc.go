package runtime

import (
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// ContextDoc is the ctx a function is given with its event: its activation
// and deadline, whose function it is, what started the invocation and who
// asked for it. Every runtime gives the same document.
func ContextDoc(request domain.InvocationRequest) map[string]any {
	return map[string]any{
		"activation_id": request.ActivationID,
		"deadline_ms":   request.DeadlineMS,
		"tenant":        request.Tenant,
		"namespace":     request.Namespace,
		"function":      request.Ref.Function,
		"ref": map[string]any{
			"alias":   request.Ref.Alias,
			"version": request.Ref.Version,
		},
		// What started the invocation: for example the schedule and tick, the
		// topic of a subscription, and "attempt" for work that is retried.
		"trigger": map[string]any{"type": request.Trigger.Type, "source": TriggerSource(request.Trigger)},
		"principal": map[string]any{
			"sub":   request.Principal.Sub,
			"roles": request.Principal.Roles,
		},
	}
}

// EncodeRequest is the document a runtime that runs a function outside Go
// hands it: {"event": ..., "ctx": ...}, with the ctx of ContextDoc.
func EncodeRequest(request domain.InvocationRequest) ([]byte, error) {
	return json.Marshal(map[string]any{
		"event": request.Event,
		"ctx":   ContextDoc(request),
	})
}

// TriggerSource is what a function sees, as ctx.trigger.source, of where its
// invocation came from. Every runtime passes it.
func TriggerSource(trigger domain.Trigger) map[string]any {
	source := make(map[string]any, len(trigger.Source))
	for k, v := range trigger.Source {
		// The retry policy is the platform's business.
		if k != "retry_policy" {
			source[k] = v
		}
	}
	return source
}
