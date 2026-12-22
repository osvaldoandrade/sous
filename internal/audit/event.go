// Package audit implements the control-plane audit log stream described
// in wiki/Operators-Observability.md (Audit section) and Roadmap epic E6.03.
//
// The package is intentionally narrow: it holds the Sink abstraction with
// three first-party implementations (stdout JSON, codeQ topic, HMAC-signed
// webhook), and builds the Recorder of internal/app/audit on them. The
// Recorder emits events *after* a successful control-plane mutation.
// Emission only happens on the success path so we never log a phantom
// mutation; failure-paths can call EmitFailure explicitly when a typed error
// outcome ("denied" / "error") is required.
//
// Event is an append-only contract, kept by domain.AuditEvent. Fields are
// additive; the SchemaVersion field exists so consumers can fan out on the
// wire schema independently from the in-process Go struct.
package audit

import (
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// SchemaVersion is the current Event schema version.
const SchemaVersion = domain.AuditSchemaVersion

// Outcome captures the high-level result of an attempted control-plane
// mutation.
type Outcome = domain.AuditOutcome

const (
	// OutcomeSuccess is recorded after the kv mutation commits.
	OutcomeSuccess = domain.AuditSuccess
	// OutcomeDenied is recorded when authn/authz blocks a mutation.
	OutcomeDenied = domain.AuditDenied
	// OutcomeError is recorded when a mutation reaches the persistence
	// layer but fails (validation, kv write error, etc.).
	OutcomeError = domain.AuditError
)

// Event is the canonical audit record for a control-plane mutation.
type Event = domain.AuditEvent

// NewEvent populates the always-on fields (SchemaVersion, Timestamp)
// while leaving the caller in charge of the semantic fields. Use this
// rather than building Event literals so the schema version stays in
// one place.
func NewEvent(tenant, actor, action, resource string, outcome Outcome) Event {
	return Event{
		SchemaVersion: SchemaVersion,
		Timestamp:     time.Now().UTC(),
		Tenant:        tenant,
		Actor:         actor,
		Action:        action,
		Resource:      resource,
		Outcome:       outcome,
	}
}
