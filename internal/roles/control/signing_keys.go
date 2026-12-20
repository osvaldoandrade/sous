package control

// Signing-key management surface for E5.02. Tenants rotate an Ed25519
// public key that the publish handler verifies signatures against. The
// private half is returned exactly once on rotate; the control plane
// keeps only the public material, of the active key and of every key a
// rotation replaced, which still verifies the versions it signed.
//
// See wiki/Operators-Security.md ("Signing") and wiki/Developers-REST-API.md
// ("Signing keys").

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// SignatureHeader is the HTTP header the publishing agent stamps with
// <kid>:<base64 detached signature> (signing.Header). Documented in
// wiki/Managing-Functions-Signing-and-SBOM.md.
const SignatureHeader = "X-CS-Signature"

// rotateSigningKeyResponse is the rotate-endpoint return shape. The
// PrivateKey field is the *only* place the private bytes are ever
// returned by the control plane; subsequent GETs return the public
// half only. Callers must persist PrivateKey before discarding the
// response. See wiki/Operators-Security.md "Key lifecycle".
type rotateSigningKeyResponse struct {
	KID         string `json:"kid"`
	Algorithm   string `json:"algorithm"`
	PublicKey   []byte `json:"public_key"`
	PrivateKey  []byte `json:"private_key"`
	CreatedAtMS int64  `json:"created_at_ms"`
}

// rotateSigningKey generates a fresh Ed25519 key pair, persists the
// public half (and metadata), and returns the private half to the caller
// once.
func (s *server) rotateSigningKey(w http.ResponseWriter, r *http.Request) {
	principal, tenant, ok := s.authorizeTenantOnly(w, r, "cs:tenant:signing-key:rotate")
	if !ok {
		return
	}
	if err := domain.ValidateTenant(tenant); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}

	pair := signing.Generate()
	rec := domain.SigningKey{
		KID:         shortKID(),
		Algorithm:   signing.Algorithm,
		PublicKey:   pair.Public,
		CreatedAtMS: time.Now().UnixMilli(),
	}
	// Rotation replaces the active key; the store keeps the one it replaces.
	if err := s.store.PutSigningKey(r.Context(), tenant, rec); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "tenant.signing_key.rotate",
		fmt.Sprintf("tenant://%s/signing-keys/%s", tenant, rec.KID),
		map[string]any{"kid": rec.KID, "algorithm": rec.Algorithm})

	httpx.WriteJSON(w, http.StatusOK, rotateSigningKeyResponse{
		KID:         rec.KID,
		Algorithm:   rec.Algorithm,
		PublicKey:   rec.PublicKey,
		PrivateKey:  pair.Private,
		CreatedAtMS: rec.CreatedAtMS,
	})
}

// getActiveSigningKey returns the active public-key metadata for the
// tenant. The private half is never returned — the caller had its one
// shot at rotate time.
func (s *server) getActiveSigningKey(w http.ResponseWriter, r *http.Request) {
	_, tenant, ok := s.authorizeTenantOnly(w, r, "cs:tenant:signing-key:read")
	if !ok {
		return
	}
	if err := domain.ValidateTenant(tenant); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	rec, err := signing.LoadActiveTenantKey(r.Context(), s.store, tenant, cserrors.CSSignatureKeyNotFound)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, rec)
}

// authorizeTenantOnly is the signing-keys variant of authorize(). The
// existing authorize() reads {namespace} and {name} URL params which
// the signing endpoints do not carry — we extract only the tenant and
// run the same principal/role checks.
func (s *server) authorizeTenantOnly(w http.ResponseWriter, r *http.Request, action string) (authz.Principal, string, bool) {
	principal, ok := authz.PrincipalFromContext(r.Context())
	if !ok {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return authz.Principal{}, "", false
	}
	tenant := chi.URLParam(r, "tenant")
	if !authz.TenantMatches(principal, tenant) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
		return authz.Principal{}, "", false
	}
	if !authz.CheckAction(principal, action) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
		return authz.Principal{}, "", false
	}
	return principal, tenant, true
}

// shortKID returns the opaque key identifier the rotate endpoint stamps
// onto every new key. Length matches what the rest of the codebase
// uses for similar opaque IDs (12 hex chars from a uuid).
func shortKID() string {
	return "kid_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
}

// verifyPublishSignature centralises the publish-time signature check.
// cfg is the configuration the version is stored with, the manifest's
// defaults filled in; the signature covers it (signing.VersionPayload).
// Returns the BundleSignature record to persist (nil when the caller
// did not supply one and required=false), or a typed CSError.
//
//   - Missing header + required=true  -> CS_SIGNATURE_MISSING (400)
//   - Missing header + required=false -> (nil, nil) — backwards compat
//   - Not <kid>:<base64 signature>    -> CS_SIGNATURE_INVALID (400)
//   - No tenant key registered        -> CS_SIGNATURE_KEY_NOT_FOUND (404)
//   - kid is not the active key       -> CS_SIGNATURE_INVALID (400)
//   - Signature does not verify       -> CS_SIGNATURE_INVALID (400)
func verifyPublishSignature(r *http.Request, store persistence.Provider, required bool, shaHex, tenant, namespace, function string, cfg domain.VersionConfig) (*domain.BundleSignature, error) {
	hdr := strings.TrimSpace(r.Header.Get(SignatureHeader))
	if hdr == "" {
		if required {
			return nil, cserrors.New(cserrors.CSSignatureMissing,
				"X-CS-Signature header is required (plugins.signing.required is true)")
		}
		return nil, nil
	}
	kid, sig, err := signing.ParseHeader(hdr)
	if err != nil {
		return nil, cserrors.Wrap(cserrors.CSSignatureInvalid,
			"X-CS-Signature must be <kid>:<base64 signature>", err)
	}
	key, err := signing.LoadActiveTenantKey(r.Context(), store, tenant, cserrors.CSSignatureKeyNotFound)
	if err != nil {
		return nil, err
	}
	// A key that a rotation replaced verifies the versions it signed, but
	// signs no new ones.
	if kid != key.KID {
		return nil, cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("the signature names the key %s; the active key of the tenant is %s", kid, key.KID))
	}
	if key.Algorithm != signing.Algorithm {
		return nil, cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("tenant key uses unsupported algorithm %q", key.Algorithm))
	}
	payload, err := signing.VersionPayload(kid, shaHex, tenant, namespace, function, cfg)
	switch {
	case errors.Is(err, signing.ErrNotCanonicalizable):
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "the configuration cannot be signed", err)
	case err != nil:
		return nil, cserrors.Wrap(cserrors.CSInternal, "cannot build the signed payload", err)
	}
	if !signing.Verify(payload, sig, key.PublicKey) {
		return nil, cserrors.New(cserrors.CSSignatureInvalid,
			"the signature does not verify for this bundle and configuration with the active key of the tenant")
	}
	return &domain.BundleSignature{
		KID:       key.KID,
		Algorithm: signing.Algorithm,
		Sig:       sig,
		SignedAt:  time.Now().UnixMilli(),
	}, nil
}
