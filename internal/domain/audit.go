package domain

import (
	"encoding/json"
	"time"
)

// AuditSchemaVersion is the current AuditEvent schema version. Bump this
// when the wire shape changes in a non-additive way (no such change is
// planned; the contract is meant to evolve additively).
const AuditSchemaVersion = "1"

// AuditOutcome captures the high-level result of an attempted control-plane
// mutation. Auditors and SIEMs filter on this column heavily, so we expose a
// small enumerated set instead of arbitrary strings.
type AuditOutcome string

const (
	// AuditSuccess is recorded after the kv mutation commits.
	AuditSuccess AuditOutcome = "success"
	// AuditDenied is recorded when authn/authz blocks a mutation.
	AuditDenied AuditOutcome = "denied"
	// AuditError is recorded when a mutation reaches the persistence layer
	// but fails (validation, kv write error, etc.).
	AuditError AuditOutcome = "error"
)

// AuditEvent is the canonical audit record for a control-plane mutation.
//
// The shape mirrors the wiki/Operators-Observability.md "Audit" section. The
// docs are the authoritative contract; this struct is the in-process view of
// that contract. It is append-only: fields are additive, and SchemaVersion
// lets consumers fan out on the wire schema independently from the Go struct.
type AuditEvent struct {
	// SchemaVersion is the wire-schema version (currently "1").
	SchemaVersion string `json:"schema_version"`
	// EventID uniquely identifies this event. Consumers use it to
	// dedupe at-least-once delivery.
	EventID string `json:"event_id,omitempty"`
	// Timestamp is when the event was emitted (after commit).
	Timestamp time.Time `json:"ts"`
	// Tenant scopes every event. Cross-tenant reads are forbidden by
	// the replay endpoint.
	Tenant string `json:"tenant"`
	// Actor is the authenticated principal sub. Empty for the rare
	// pre-authn failure path.
	Actor string `json:"actor,omitempty"`
	// Action is the dotted action name (e.g., "function.publish").
	// One control-plane handler emits exactly one Action value.
	Action string `json:"action"`
	// Resource is a URN-style identifier for the affected object
	// (e.g., fn://tenant/ns/name@v3).
	Resource string `json:"resource"`
	// Outcome is one of AuditSuccess / AuditDenied / AuditError.
	Outcome AuditOutcome `json:"outcome"`
	// RequestID propagates the X-Request-Id header so audit lines
	// correlate with API request logs.
	RequestID string `json:"request_id,omitempty"`
	// Detail is an open map for additional structured context
	// (e.g., draft_id, version, alias). Callers MUST keep this
	// allowlisted; never put secret material or bundle bytes here.
	Detail map[string]any `json:"detail,omitempty"`
}

// Marshal returns the canonical JSON encoding of the event. The codeQ and
// webhook sinks use this directly so the wire encoding is uniform.
func (e AuditEvent) Marshal() ([]byte, error) {
	return json.Marshal(e)
}
