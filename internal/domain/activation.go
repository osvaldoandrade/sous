package domain

import "time"

// Activation is the record of one invocation: what ran, why, how it ended,
// and where it sits in the tree of invocations that functions started.
type Activation struct {
	ActivationID    string            `json:"activation_id"`
	Tenant          string            `json:"tenant"`
	Namespace       string            `json:"namespace"`
	Function        string            `json:"function"`
	Ref             Ref               `json:"ref"`
	Trigger         Trigger           `json:"trigger"`
	Status          string            `json:"status"`
	StartMS         int64             `json:"start_ms"`
	EndMS           int64             `json:"end_ms,omitempty"`
	DurationMS      int64             `json:"duration_ms,omitempty"`
	ResultTruncated bool              `json:"result_truncated"`
	Error           *InvocationError  `json:"error,omitempty"`
	Result          *FunctionResponse `json:"result,omitempty"`
	RequestID       string            `json:"request_id,omitempty"`
	ResolvedVersion int64             `json:"resolved_version,omitempty"`
	// ParentActivationID links a child activation back to the activation
	// whose user code triggered it. Empty for root activations (i.e. the
	// first hop of a call chain). Propagated via the X-CS-Parent-Activation
	// header injected by the runtime egress shim. See wiki/Operators-Observability.md.
	ParentActivationID string `json:"parent_activation_id,omitempty"`
	// RootActivationID identifies the top of the call tree this activation
	// belongs to. Roots have RootActivationID == ActivationID; children
	// inherit it from their parent. Used by the /tree endpoint to bound
	// graph traversal to a single decision tree.
	RootActivationID string `json:"root_activation_id,omitempty"`
	// SamplingDecision records the reason this activation was retained or
	// reduced to a skeleton row. Populated by the E7.02 sampler; empty for
	// pre-E7.02 records and for triggers using the default always-on
	// policy. Values are one of the SamplingDecision* constants.
	SamplingDecision string `json:"sampling_decision,omitempty"`
}

// FinishedActivation is an activation that reached its final state and was
// not recorded when it started, with the log to keep with it and how long
// both are kept.
type FinishedActivation struct {
	Activation Activation
	// Logs is the log of the activation; nil keeps an empty one.
	Logs []string
	TTL  time.Duration
}
