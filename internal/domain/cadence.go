package domain

// CadenceConfig is the optional Cadence-aware section of a Manifest.
// It identifies functions that need different treatment at publish time
// because they execute under Cadence's deterministic replay model.
//
// Kind selects the manifest's Cadence role. Two values are defined:
//
//   - "activity" (default): the function executes as a Cadence Activity.
//     Activities run once per attempt, can perform IO, and may call any
//     nondeterministic API. This is the v0.1 behaviour and the default
//     when the field is omitted.
//
//   - "workflow": the function executes as a Cadence Workflow. Workflow
//     code is replayed against its history on every decision, so it must
//     be deterministic — see internal/cadence/determinism and
//     wiki/Event-Sources-Cadence-Activities.md for the banned-API list enforced
//     at publish time (E8.03).
//
// Append-only: new Cadence-aware fields land at the bottom of this struct
// so existing manifests round-trip with byte-identical JSON encoding.
type CadenceConfig struct {
	Kind string `json:"kind,omitempty"`
}

// CadenceKind* are the recognised values for CadenceConfig.Kind.
const (
	CadenceKindActivity = "activity"
	CadenceKindWorkflow = "workflow"
)

// CadenceBindingKind* mirror the manifest-side constants for the
// WorkerBinding.Kind field added in E8.01. The string values are
// intentionally identical so a binding's Kind field round-trips with
// the manifest's cadence.kind without translation. Keeping them as
// separate identifiers means a future divergence (e.g., "child" for
// a child-workflow-only binding) is a single-symbol change.
const (
	CadenceBindingKindActivity = "activity"
	CadenceBindingKindWorkflow = "workflow"
)

// WorkerBinding ties a Cadence domain and task list to functions: which
// function runs each activity type the task list carries.
type WorkerBinding struct {
	Tenant      string         `json:"tenant"`
	Namespace   string         `json:"namespace"`
	Name        string         `json:"name"`
	Domain      string         `json:"domain"`
	Tasklist    string         `json:"tasklist"`
	WorkerID    string         `json:"worker_id"`
	ActivityMap map[string]Ref `json:"activity_map"`
	Pollers     struct {
		Activity int `json:"activity"`
	} `json:"pollers"`
	Limits struct {
		MaxInflightTasks int `json:"max_inflight_tasks"`
	} `json:"limits"`
	Enabled bool `json:"enabled"`
	// InputCodec selects the codec used to decode Activity input bytes
	// before the function sees them. Empty defaults to JSON for backward
	// compatibility — bindings created before E8.02 keep behaving as if
	// "json" was set. Recognised values: "json", "msgpack", "raw".
	InputCodec string `json:"input_codec,omitempty"`
	// OutputCodec selects the codec used to encode the function's
	// FunctionResponse before shipping it to RespondActivityTaskCompleted.
	// Empty defaults to JSON. Recognised values: "json", "msgpack", "raw".
	OutputCodec string `json:"output_codec,omitempty"`
	// Kind selects which Cadence task surface this binding polls:
	//
	//   - "activity" (default, also when omitted): the poller long-polls
	//     ActivityTasks on the tasklist and routes them through the
	//     ActivityMap to a cs function — the v0.1 behaviour.
	//   - "workflow": the poller long-polls DecisionTasks and dispatches
	//     them to the workflow executor (internal/cadence/workflow). The
	//     workflow function authored in cs-js produces a list of
	//     Decisions which the executor ships back to Cadence via
	//     RespondDecisionTaskCompleted. Workflow bundles are subject to
	//     the determinism linter at publish time.
	//
	// Append-only: this field landed in E8.01 and is intentionally last
	// so pre-E8.01 WorkerBinding JSON round-trips byte-identically with
	// Kind == "" (which the poller treats as activity for back-compat).
	Kind string `json:"kind,omitempty"`
}
