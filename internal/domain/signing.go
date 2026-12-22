package domain

// BundleSignature is the detached signature record persisted on every
// signed Version. The shape is stable across releases — adding a
// new algorithm means a new Algorithm value, not a new struct.
//
//   - KID: short opaque identifier the control plane assigned to the
//     signing key when the tenant rotated it. The invoker uses KID to
//     look up the verification key, not to derive any trust.
//   - Algorithm: canonical algorithm tag (e.g. signing.Algorithm).
//   - Sig: the raw detached signature bytes (not base64). JSON encoding
//     handles base64 transparently via []byte semantics.
//   - SignedAt: agent-recorded UNIX millis of the signing moment.
//     Informational only; the canonical signed payload does NOT include
//     this field so clock skew between agents never invalidates a
//     signature. See wiki/Operators-Security.md.
type BundleSignature struct {
	KID       string `json:"kid"`
	Algorithm string `json:"algorithm"`
	Sig       []byte `json:"sig"`
	SignedAt  int64  `json:"signed_at_ms,omitempty"`
}

// SigningKey is the record of a tenant's signing key.
// Only the public key bytes and metadata live in the control plane —
// the private half is returned to the rotating caller once and dropped.
// RevokedAtMS, when set, is when the tenant revoked the key: it signs and
// verifies nothing from then on.
type SigningKey struct {
	KID         string `json:"kid"`
	Algorithm   string `json:"algorithm"`
	PublicKey   []byte `json:"public_key"`
	CreatedAtMS int64  `json:"created_at_ms"`
	RevokedAtMS int64  `json:"revoked_at_ms,omitempty"`
}

// Revoked reports whether the tenant revoked the key.
func (k SigningKey) Revoked() bool { return k.RevokedAtMS != 0 }
