package domain

import (
	"fmt"
	"strings"
)

// Ref names what an invocation runs: a function and either an alias or a
// version number. An empty alias and a zero version mean the latest version.
type Ref struct {
	Function string `json:"function"`
	Alias    string `json:"alias,omitempty"`
	Version  int64  `json:"version,omitempty"`
}

// Principal is who asks for an invocation: the subject of their token and
// the roles it carries.
type Principal struct {
	Sub   string   `json:"sub"`
	Roles []string `json:"roles"`
}

// Trigger says what started an invocation (http, api, schedule, cadence,
// subscription...) and carries what the source knows about it.
type Trigger struct {
	Type   string         `json:"type"`
	Source map[string]any `json:"source"`
	// Sampling is the optional per-trigger sampling policy introduced by
	// E7.02. nil (or zero-value) preserves the pre-E7.02 behaviour of
	// recording every activation; see sampling.go for the
	// policy shape and internal/observability for the Decider contract
	// that consumes it.
	Sampling *SamplingPolicy `json:"sampling,omitempty"`
}

// InvocationRequest is one invocation of a function, as the roles hand it to
// the invoker: which activation it is, who asked, what runs and with what
// event, and by when it must end.
type InvocationRequest struct {
	ActivationID string    `json:"activation_id"`
	RequestID    string    `json:"request_id"`
	Tenant       string    `json:"tenant"`
	Namespace    string    `json:"namespace"`
	Ref          Ref       `json:"ref"`
	Trigger      Trigger   `json:"trigger"`
	Principal    Principal `json:"principal"`
	DeadlineMS   int64     `json:"deadline_ms"`
	Event        any       `json:"event"`
	// NewActivation says that ActivationID was made for this request a
	// moment ago, for a caller that waits, and so names no activation on
	// record. It never travels: a request read from a queue or from another
	// process does not have it, and its activation is looked for. A Keyed
	// request is never new.
	NewActivation bool `json:"-"`
	// CadenceTaskToken is the token of the Cadence activity the invocation
	// runs, by which the invoker records the function's heartbeats. Empty
	// for any other trigger. The function does not see it.
	CadenceTaskToken []byte `json:"cadence_task_token,omitempty"`
	// Keyed says that the caller named the activation, as a call with an
	// Idempotency-Key does, and may make the call again under that name: the
	// invoker answers a repeat with the stored outcome, so the record must
	// be written before the first answer.
	Keyed bool `json:"keyed,omitempty"`
}

// LocalActivity reports whether the invocation runs a local activity of a
// workflow: an activity that the Cadence poller runs itself, in the decision
// task of the workflow that asks for it. Cadence has no task of it, so the
// invocation carries no CadenceTaskToken; the source of its trigger says
// that it is local.
func (r InvocationRequest) LocalActivity() bool {
	local, _ := r.Trigger.Source["local"].(bool)
	return r.Trigger.Type == "cadence" && local
}

// The values of InvokeAPIRequest.Mode, also recorded in the trigger source.
const (
	InvokeModeSync  = "sync"
	InvokeModeAsync = "async"
)

// CallerWaits reports whether somebody waits for the result of the invocation
// until its deadline: an HTTP client, a synchronous API call, a Cadence
// activity or a function that called this one (TriggerInvoke).
func (r InvocationRequest) CallerWaits() bool {
	switch r.Trigger.Type {
	case "http", "cadence", TriggerInvoke:
		return true
	case "api":
		mode, _ := r.Trigger.Source["mode"].(string)
		return mode == InvokeModeSync
	}
	return false
}

// InvocationError is how a failed activation failed: the type of the failure
// (Exception, Timeout, MemoryLimitExceeded...) and what the function said.
type InvocationError struct {
	Type    string `json:"type,omitempty"`
	Message string `json:"message,omitempty"`
	Stack   string `json:"stack,omitempty"`
	// Code is the code the function chose for its failure, such as
	// CARD_DECLINED, when it failed with one (see ValidateFunctionErrorCode).
	// A failure the platform detected has none.
	Code string `json:"code,omitempty"`
	// Retryable is what the function said of its failure: whether running
	// the work again may succeed. Nil when it said nothing. The retry of
	// queued work honours it.
	Retryable *bool `json:"retryable,omitempty"`
}

// FunctionResponse is what a function answered: an HTTP status, headers and
// a body, base64 when IsBase64Encoded.
type FunctionResponse struct {
	StatusCode      int               `json:"statusCode"`
	Headers         map[string]string `json:"headers,omitempty"`
	Body            string            `json:"body,omitempty"`
	IsBase64Encoded bool              `json:"isBase64Encoded,omitempty"`
}

// InvocationResult is the outcome of an invocation, given to a caller that
// waits for it.
type InvocationResult struct {
	ActivationID string            `json:"activation_id"`
	RequestID    string            `json:"request_id"`
	Status       string            `json:"status"`
	DurationMS   int64             `json:"duration_ms"`
	Result       *FunctionResponse `json:"result,omitempty"`
	Error        *InvocationError  `json:"error,omitempty"`
}

// ValidateResultShape reports whether a function's answer can be sent as an
// HTTP response: a status from 100 to 599 and no empty header name.
func ValidateResultShape(res *FunctionResponse) error {
	if res == nil {
		return nil
	}
	if res.StatusCode < 100 || res.StatusCode > 599 {
		return fmt.Errorf("statusCode out of range")
	}
	for k := range res.Headers {
		if strings.TrimSpace(k) == "" {
			return fmt.Errorf("header key is empty")
		}
	}
	return nil
}

// IntersectsRoles reports whether principal holds one of the required roles.
// No required role means nobody qualifies.
func IntersectsRoles(required []string, principal Principal) bool {
	if len(required) == 0 {
		return false
	}
	set := make(map[string]struct{}, len(principal.Roles))
	for _, role := range principal.Roles {
		set[role] = struct{}{}
	}
	for _, role := range required {
		if _, ok := set[role]; ok {
			return true
		}
	}
	return false
}
