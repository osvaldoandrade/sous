package api

// Activation is a run of a function, the answer of GET
// /v1/tenants/{tenant}/activations/{activation_id}. As an item of GET
// /v1/tenants/{tenant}/activations it is a finished run without its result
// and the stack of its error, and with the message of the error cut to 1024
// bytes.
type Activation struct {
	ActivationID string      `json:"activation_id"`
	Tenant       string      `json:"tenant"`
	Namespace    string      `json:"namespace"`
	Function     string      `json:"function"`
	Ref          FunctionRef `json:"ref"`
	Trigger      Trigger     `json:"trigger"`
	// Status is queued, running, or a final state: success, error or
	// timeout. ActivationQueued and ActivationRunning are the states that
	// are not final.
	Status string `json:"status"`
	// StartMS is when the activation started running, or for a queued one
	// when it was queued.
	StartMS         int64             `json:"start_ms"`
	EndMS           int64             `json:"end_ms,omitempty"`
	DurationMS      int64             `json:"duration_ms,omitempty"`
	ResultTruncated bool              `json:"result_truncated"`
	Error           *InvocationError  `json:"error,omitempty"`
	Result          *FunctionResponse `json:"result,omitempty"`
	RequestID       string            `json:"request_id,omitempty"`
	ResolvedVersion int64             `json:"resolved_version,omitempty"`
	// ParentActivationID is the activation whose code triggered this one.
	// It is empty for the root of a call tree.
	ParentActivationID string `json:"parent_activation_id,omitempty"`
	// RootActivationID is the root of the call tree of the activation.
	RootActivationID string `json:"root_activation_id,omitempty"`
	// SamplingDecision says why the activation was kept or reduced, when a
	// sampling policy applied.
	SamplingDecision string `json:"sampling_decision,omitempty"`
}

// The states of an activation that are not final.
const (
	ActivationQueued  = "queued"
	ActivationRunning = "running"
)

// Trigger is what started an activation.
type Trigger struct {
	// Type is such as http, api, schedule, subscription or cadence.
	Type string `json:"type"`
	// Source holds details of the trigger, which differ by type.
	Source   map[string]any  `json:"source"`
	Sampling *SamplingPolicy `json:"sampling,omitempty"`
}

// SamplingPolicy says which activations of a trigger are kept in full.
type SamplingPolicy struct {
	// Mode is always (also when empty), head, tail or probabilistic.
	Mode          string  `json:"mode,omitempty"`
	HeadPerMinute int     `json:"head_per_minute,omitempty"`
	TailOnError   bool    `json:"tail_on_error,omitempty"`
	TailOnSlowMs  int     `json:"tail_on_slow_ms,omitempty"`
	Probability   float64 `json:"probability,omitempty"`
}

// ActivationLogs is a page of the log of an activation, the JSON answer of
// GET .../activations/{activation_id}/logs.
type ActivationLogs struct {
	// Chunks are the log lines of the page.
	Chunks []string `json:"chunks"`
	// Cursor is the offset after the page. It is kept for older clients;
	// NextCursor is the one to read.
	Cursor string `json:"cursor"`
	// NextCursor is the offset after the page, or empty when the page holds
	// fewer lines than the limit.
	NextCursor string `json:"next_cursor"`
	// Truncated says that the log reached its size limit and was cut.
	Truncated bool `json:"truncated"`
}

// LogEntry is a line of the log of an activation streamed as NDJSON, as a
// line of the stream, or as Server-Sent Events, as the data of an event log.
type LogEntry struct {
	// Offset is the number of the line in the log, from 0.
	Offset int64 `json:"offset"`
	// Line is what the function logged, such as "[info] started", and may
	// hold line breaks.
	Line string `json:"line"`
}

// LogTrailer ends a page of the log streamed as NDJSON, as its last line, or
// as Server-Sent Events, as the data of the event trailer.
type LogTrailer struct {
	// EOF is true when there is no more to read: the log is complete, which
	// it is once its activation finished, and the page reaches its end.
	// Until then a client that follows the log asks again from NextCursor.
	EOF bool `json:"eof"`
	// NextCursor is the cursor of the line after the page.
	NextCursor string `json:"next_cursor"`
	Truncated  bool   `json:"truncated"`
}

// ActivationTree is the answer of GET .../activations/{activation_id}/tree:
// the activation and the ones its code triggered, within the caps.
type ActivationTree struct {
	ActivationID string `json:"activation_id"`
	// MaxDepth is the depth the walk stops at.
	MaxDepth int `json:"max_depth"`
	// MaxNodes is the number of nodes the walk stops at.
	MaxNodes int                 `json:"max_nodes"`
	Tree     *ActivationTreeNode `json:"tree"`
	// Truncated says that the tree was cut at MaxDepth or MaxNodes.
	Truncated bool `json:"truncated"`
}

// ActivationTreeNode is an activation in a call tree. A node whose record is
// gone has its IDs only.
type ActivationTreeNode struct {
	ActivationID       string                `json:"activation_id"`
	ParentActivationID string                `json:"parent_activation_id,omitempty"`
	RootActivationID   string                `json:"root_activation_id,omitempty"`
	Function           string                `json:"function,omitempty"`
	Version            int64                 `json:"version,omitempty"`
	TriggerType        string                `json:"trigger_type,omitempty"`
	Status             string                `json:"status,omitempty"`
	StartMS            int64                 `json:"start_ms,omitempty"`
	DurationMS         int64                 `json:"duration_ms,omitempty"`
	Children           []*ActivationTreeNode `json:"children,omitempty"`
}
