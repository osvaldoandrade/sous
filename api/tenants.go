package api

import "time"

// EgressPolicy is the outbound network policy of a tenant. The block of
// private addresses applies whatever it says.
type EgressPolicy struct {
	// AllowedHosts are host names, or *.domain wildcards, that may be
	// reached. Case does not matter.
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
	// AllowedCIDRs are IP addresses or CIDR ranges that may be reached.
	AllowedCIDRs []string `json:"allowed_cidrs,omitempty"`
	// DeniedHosts may not be reached; they are checked before AllowedHosts.
	DeniedHosts []string `json:"denied_hosts,omitempty"`
	// DefaultDeny refuses what nothing allows; false refuses DeniedHosts only.
	DefaultDeny bool `json:"default_deny"`
	// UpdatedAtMS is when the policy was last written. The server sets it.
	UpdatedAtMS int64 `json:"updated_at_ms,omitempty"`
}

// AppliedEgressPolicy is the egress policy that applies to the functions of a
// tenant, the answer of GET and PUT /v1/tenants/{tenant}/egress-policy and the
// body of the PUT: the tenant's own, or the empty policy when it has none.
type AppliedEgressPolicy struct {
	EgressPolicy
	// Configured says whether the tenant has a policy of its own. The server
	// sets it; a request may carry it, and it is ignored.
	Configured bool `json:"configured"`
}

// AuditEvent is a change made through the control plane.
type AuditEvent struct {
	SchemaVersion string    `json:"schema_version"`
	EventID       string    `json:"event_id,omitempty"`
	Timestamp     time.Time `json:"ts"`
	Tenant        string    `json:"tenant"`
	// Actor is the sub of the principal that made the change.
	Actor string `json:"actor,omitempty"`
	// Action is such as function.publish.
	Action string `json:"action"`
	// Resource is such as fn://tenant/namespace/name@v3.
	Resource string `json:"resource"`
	// Outcome is success, denied or error.
	Outcome   string `json:"outcome"`
	RequestID string `json:"request_id,omitempty"`
	// Detail says more about the change. It holds no secrets.
	Detail map[string]any `json:"detail,omitempty"`
}

// AuditHistory is the answer of GET /v1/tenants/{tenant}/audit.
type AuditHistory struct {
	Events []AuditEvent `json:"events"`
}

// SigningKey is the public half of the Ed25519 key a tenant signs its
// bundles with, the answer of GET /v1/tenants/{tenant}/signing-keys/active.
type SigningKey struct {
	KID         string `json:"kid"`
	Algorithm   string `json:"algorithm"`
	PublicKey   []byte `json:"public_key"`
	CreatedAtMS int64  `json:"created_at_ms"`
}

// RotatedSigningKey is the answer of POST
// /v1/tenants/{tenant}/signing-keys/rotate: the new key pair. PrivateKey is
// in this answer only, and cannot be read again.
type RotatedSigningKey struct {
	KID         string `json:"kid"`
	Algorithm   string `json:"algorithm"`
	PublicKey   []byte `json:"public_key"`
	PrivateKey  []byte `json:"private_key"`
	CreatedAtMS int64  `json:"created_at_ms"`
}
