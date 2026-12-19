# Managing Functions: Signing and SBOM

This document defines the supply-chain story for published function
versions. The platform ships two complementary primitives: an Ed25519
publish-time signature that binds the canonical bundle hash to the
tenant that produced it (E5.02), and a CycloneDX 1.5 Software Bill of
Materials emitted next to every published version (E5.03). Together
they answer two regulator-friendly questions: "did the right party
produce these bytes?" and "what is inside them?".

## Supply-chain story in two acts

At publish time, a tenant agent (a CI runner or another client of the
REST API; the `cs` CLI does not sign) computes the canonical bundle's
sha256 — see
[Managing Functions: Packages](Managing-Functions-Packages) — and
signs that sha (plus the tenant/namespace/function tuple) with the
tenant's Ed25519 private key. The sha is that of the bundle the
version will hold: when the manifest declares `imports`, the bundle
after they were frozen into it, otherwise the draft's own sha. The
signature travels in the
`X-CS-Signature` HTTP header on the publish request. The control plane
loads the tenant's active public key, verifies the signature, and
persists the result as part of the immutable `VersionRecord`. See
`internal/roles/control/signing_keys.go` and `internal/signing/ed25519.go`.

Signing is optional unless the operator requires it: with
`plugins.signing.required: false`, the default in
`config.example.yaml`, a publish without the header succeeds and the
version has no signature. See [Configuration](#configuration).

Before every invocation, the invoker re-verifies the persisted
signature against the tenant's current active public key. A signature that no longer verifies (because the
key rotated, the record was tampered with, or the bytes were swapped
out) fails the invocation with `CS_SIGNATURE_INVALID`. See
`internal/roles/invoker/signature.go`.

The publish also calls `buildSBOM` in `internal/roles/control/sbom.go`, which
builds a CycloneDX 1.5 document inventorying the bundle's runtime and
the files of the draft. The document is stored in CefasDB before the
version appears. Callers retrieve it later through
`GET /v1/.../versions/{version}/sbom`. The SBOM is part of the
version's permanent record; it is not regenerated on subsequent reads.

The two artifacts answer different audit questions and are kept on
separate evolution paths. Signing is the per-tenant identity contract;
SBOM is the per-version composition contract. Either can change
independently — a key rotation does not invalidate older SBOMs, and a
schema bump on the SBOM emitter does not invalidate older signatures.

## Signing key lifecycle

Tenants own their signing keys. The control plane stores only the
public half plus opaque metadata; the private half is generated, handed
back to the rotating caller exactly once, and immediately dropped from
control-plane memory.

### Generation

`POST /v1/tenants/{tenant}/signing-keys/rotate` generates a fresh
Ed25519 keypair via `signing.Generate` (`internal/signing/ed25519.go`).
The handler in `internal/roles/control/signing_keys.go` stores the public-key
record of the tenant and returns the private
half in the response body — the *only* time the private bytes ever
leave the control plane. Callers must persist the private bytes before
discarding the response; the control plane has no recovery path for a
lost private key.

The persisted `TenantSigningKey` record (see `internal/api/signing.go`)
captures `KID`, `Algorithm` (always `ed25519` in v0.1), `PublicKey`,
and `CreatedAtMS`. The `KID` is a short opaque identifier
(`kid_<12 hex chars>`) used by signature records to point back at the
key that produced them.

### Rotation

A second `rotate` call overwrites the active slot. There is one active
key per tenant at any moment; the control plane keeps no historical
key archive. The signature records on previously-published versions
still carry the old `KID`, but verification uses the current active
key — so a rotation effectively invalidates every version published
under the previous key.

This is a hard trade. The simpler model — single active key, no
archive — keeps the verification path tight: the invoker fetches one
key per tenant and re-verifies every invocation against it. The cost
is that a rotation is an opt-in re-publish event for every version a
tenant wants to keep verifiable. Operators who need long-lived
historical verification should keep rotations rare and announce them
ahead of time.

A future revision may introduce a small ring buffer of recently
retired public keys so that invocations right after a rotation
have a grace window. The current code path returns
`CS_SIGNATURE_INVALID` for any signature that does not verify against
the single active key.

### Revocation

There is no separate revoke endpoint in v0.1. A revoke is implemented
as a rotate: the operator generates a fresh keypair, persists the new
public key, and the platform refuses to verify any signature produced
under the old private key. The immediate side effect is that every
previously-signed version stops booting at the invoker until it is
re-published under the new key.

Tenants that need a softer revoke (e.g. revoke a CI signer but keep
production traffic running) should provision separate tenants for CI
identities, so the signing-key axis aligns with the trust axis. The
platform's tenancy model is the only revocation boundary v0.1
supports.

### Reading the active key

`GET /v1/tenants/{tenant}/signing-keys/active` returns the public-key
metadata (no private material). The handler (`getActiveSigningKey` in
`internal/roles/control/signing_keys.go`) is read-only and accepts the
`cs:tenant:signing-key:read` action. External verification tools that
want to validate a Sous-produced signature offline pull the public key
from this endpoint and then run the same `signing.Verify` routine
locally.

## The signed-manifest envelope

The signature does not cover the manifest JSON literally. It covers a
canonical byte payload derived from the bundle hash plus the (tenant,
namespace, function) tuple. The exact layout lives in
`internal/signing/payload.go`:

```
+-------------------------------------------------------------+
| "cs.bundle.signature.v1\x00"           (23 bytes, magic)    |
| uint32_be(len(bundleSHA)) | bundleSHA  (sha256 raw bytes)   |
| uint32_be(len(tenant))    | tenant     (utf-8)              |
| uint32_be(len(namespace)) | namespace  (utf-8)              |
| uint32_be(len(function))  | function   (utf-8)              |
| int64_be(version)                                           |
+-------------------------------------------------------------+
```

The `version` field is the constant `0` at publish time: the
publisher cannot know its monotonic version number in advance because
that is server-allocated, and the persisted `(sha256, tenant,
namespace, function)` tuple is itself unique once stored. The invoker
re-verifies against the same constant, so signatures round-trip
cleanly. See `publishSignedVersion` in
`internal/roles/control/signing_keys.go` and `invokeSignedVersion` in
`internal/roles/invoker/signature.go`.

### What is signed

- The 23-byte magic prefix anchors the canonical layout. A future
  version of the format will use a new magic prefix; cross-version
  forgery is structurally impossible.
- The canonical bundle sha256 binds the signature to exactly the
  bytes that produced the hash. A tampered bundle produces a
  different hash and therefore a different canonical payload, which
  fails verification.
- The tenant, namespace, and function strings prevent
  cross-resource replay. A signature stamped for
  `t_acme/payments/reconcile` cannot be replayed against
  `t_acme/payments/refund` — the payload differs, so the signature
  does not verify.

### What is not signed

- The agent's wall-clock `SignedAt`. The `BundleSignature` record
  carries `signed_at_ms` for informational use, but the canonical
  payload omits it. Clock skew between a developer's laptop, a CI
  runner, and the control plane therefore never invalidates a
  signature.
- The monotonic `version` integer. As above, this is allocated
  server-side and signed as the constant `0`.
- The manifest JSON. The signature covers the canonical bundle's
  sha256, which already covers every byte of every file in the
  bundle — including `manifest.json`. Signing the manifest
  separately would either be redundant or would create a second
  attack surface (a signed manifest that disagreed with the signed
  bundle).

### Why detached

The signature is stored as a separate `BundleSignature` record
(`internal/api/signing.go`) rather than embedded in the bundle bytes.
Two consequences flow from that choice.

The canonical bundle hash is the publisher's responsibility, and the
signature is the platform's responsibility — they are produced and
verified by different code paths and travel on different wires.

A version can carry a signature, no signature (when
`plugins.signing.required` is false), or eventually a future
signature algorithm without changing the on-disk bundle layout.
Backward compatibility is a metadata problem, not a tar-layout
problem.

## Verification semantics at invocation

The invoker re-verifies a signed version before every invocation:

1. `verifyInvokeSignature` (`internal/roles/invoker/signature.go`) is
   called once the invoker has the bundle: taken from its cache, or
   read from CefasDB and checked against its sha256 (`executeAlone`
   in `internal/roles/invoker/executor.go`).
2. If `meta.Signature == nil`, the function returns immediately. The
   legacy / opted-out case is "skip re-verification"; the invoker
   relies on the publish-time check.
3. Otherwise the helper asserts that `meta.Signature.Algorithm`
   equals `signing.Algorithm` (`ed25519`). An unknown algorithm
   fails the invocation with `CS_SIGNATURE_INVALID`.
4. The helper loads the tenant's active public key via
   `signing.LoadActiveTenantKey`. A missing key fails with
   `CS_SIGNATURE_INVALID` ("this signed bundle cannot be trusted
   right now").
5. The canonical payload is recomputed from the persisted sha256 and
   the request tuple.
6. `signing.Verify` runs the Ed25519 verification. A `false`
   return fails the invocation with `CS_SIGNATURE_INVALID`.

The invoker caches the bytes of a bundle by their sha256, so a bundle
it has already read and checked is not read again. The version record
and the tenant's active key are not cached: both are read from CefasDB
for every invocation, so a key rotation takes effect immediately.

## SBOM format

Sous emits CycloneDX 1.5 JSON. The choice is pinned to CycloneDX
(not SPDX) because it has stronger first-class file-component
support, which lets the platform list every file inside the bundle
without straining the schema. The version is pinned to 1.5 because
it is widely supported by downstream scanners and is the version
called out in the E5.03 ticket. See
`internal/sbom/cyclonedx.go` (`SpecVersion = "1.5"`).

### Document shape

`internal/sbom/cyclonedx.go` builds the document by hand on top of
`encoding/json`. Determinism is the load-bearing property:

- Every component slice is sorted by `bom-ref` before encoding.
- Every map keyset is alphabetised.
- The document `serialNumber` is derived from the bundle's sha256, so
  replaying a publish for the same canonical bundle yields a
  byte-identical SBOM document.

The document lists, at minimum:

- The runtime declared by the manifest (e.g. `cs-js`) as an
  `application` or `framework` component.
- One CycloneDX `file` component per bundled file, each with its own
  sha256 hash.

The SBOM schema (`internal/sbom/cyclonedx.go`) also reserves two
optional slots: an `Imports` slice that becomes one CycloneDX
`library` per import-map entry (E5.01), and a `SigningIdentity`
record — KID, algorithm, and a fingerprint of the active public
key — that downstream tooling can render. The current publish path
(`buildSBOM` in `internal/roles/control/sbom.go`) populates the
file and runtime components from the bundle and leaves both
optional slots empty in v0.1; a future revision will weave the
import-map entries and the BundleSignature record into the same
SBOM document so the "what is inside" and "who signed it" answers
travel together.

The `ContentType` constant
(`application/vnd.cyclonedx+json; version=1.5`) is the IANA-registered
media type the SBOM endpoint uses on its response, so downstream
scanners can stream the body straight into a CycloneDX parser.

### Where it is attached

`buildSBOM` in `internal/roles/control/sbom.go` runs before the version is
written: if the SBOM cannot be built or stored, the publish fails and no
version appears. The platform refuses to silently store an un-SBOMed
version, because regulated tenants would rather see a publish fail than
discover a gap during an audit.

`store.PublishVersion` writes the SBOM together with the bundle, and the
version record refers to it. The read endpoint reads it with
`store.GetSBOM`. There is no separate cache.

### The GET /sbom endpoint

The full URL is:

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom
```

The handler `getVersionSBOM` (`internal/roles/control/sbom.go`) requires the
`cs:function:read` action (the same action that
`GET .../functions/{name}` requires). The response body is the raw CycloneDX
JSON document with the IANA content type, so a downstream tool such as
Grype, Trivy, or a custom regulator script can curl the URL and pipe
the bytes straight into its parser.

A missing version returns `400 CS_VALIDATION_FAILED` ("sbom not
found") rather than a synthesised empty body. A version that exists
but has no SBOM stored gets the same answer, so the endpoint does not
tell "this version predates SBOM emission" (re-publish to backfill)
from "this version does not exist" (the caller has the wrong ref).

## Threat model

The signing and SBOM machinery defends against four specific failure
modes.

### Forged manifests

Without the signature gate, an attacker who breached the publish path
could write a manifest declaring elevated capabilities (a wider HTTP
allowlist, broader KV prefixes) for a function that has none.

The signature gate blocks this because the canonical bundle sha256
covers `manifest.json` byte-for-byte. An attacker who tampered with
the manifest produces a new sha256, which produces a new canonical
signing payload, which the tenant's private key did not sign.
Verification fails at publish (`verifyPublishSignature`) or at
invocation (`verifyInvokeSignature`); either way the bytes never run.
The gate is only closed with `plugins.signing.required: true`. With
the default, `false`, the attacker publishes the forged bundle without
a signature, and the version runs.

### Key compromise

If a tenant's private key leaks, the attacker can sign arbitrary
bundles against the tenant's namespace. The defensive move is a
key rotation: a fresh `rotate` call replaces the active public key,
the leaked private key stops producing verifiable signatures, and
every version published under the compromised key stops booting at
the invoker. The trade is that legitimately-published versions also
stop verifying — re-publish is the cost of revocation.

This is a load-bearing tradeoff. The defender wants two things — fast
recovery and continuity — and v0.1 trades continuity for fast
recovery. The future ring-buffer of retired keys mentioned in the
rotation section walks that back, at the cost of the verifier needing
to consult multiple keys per invocation.

### Rollback attacks

A rollback attack swaps a current bundle for an older, vulnerable
bundle that the same key once signed. Sous mitigates this in two
ways. The version number is monotonic and operator-visible, so a
suspicious downgrade is detectable from the audit ledger. The
content-address (sha256) of the deployed version is on every
activation log, so a forensic comparison against the supposed-current
version is a single grep.

The platform does not currently include the version number in the
canonical signing payload (it signs `version=0`), which means a
signature is technically replayable across versions of the same
function — the same tenant could re-use a signature it produced
yesterday to publish the same bytes today and the platform would
accept it. The cost of this is small because the bytes are unchanged
and the bundle hash is unchanged; the audit ledger still records two
distinct publish events. A future revision that signs the real
version number would close this completely.

### Tampered storage

If someone swapped a version's bundle bytes in CefasDB, the sha256 stored
on the `VersionRecord` would give it away: the invoker recomputes the
sha256 of every bundle it reads from storage and rejects a mismatch
("bundle sha mismatch"). A bundle that is already in the invoker's
cache was checked when it was read, and is found there by the sha256
on the record, so swapped bytes in storage never reach it. If the sha256 on the record was changed as well, the
signature of a signed version no longer verifies
(`CS_SIGNATURE_INVALID`).

These checks do not protect against an attacker who can write to every
record, because the tenant's public key is stored in the same database
and can be replaced too. Access to CefasDB has to be restricted to the
Sous services; see [Operators: Security](Operators-Security).

## Configuration

Two settings govern the signing posture:

- `plugins.signing.required` — when true, publishes without
  `X-CS-Signature` fail with `CS_SIGNATURE_MISSING`. When false
  (the default in `config.example.yaml`), publishes without a signature
  succeed and the version is marked `Signature == nil`. Either way, a
  header that is sent must verify. See
  `internal/roles/control/signing_keys.go`.
- A signed publish needs a tenant key: the tenant must call `rotate`
  at least once before it. A signature sent before then fails with
  `CS_SIGNATURE_KEY_NOT_FOUND`, whatever `required` says.

Operators rolling out signing for the first time should set
`required=false`, encourage tenants to rotate keys and start signing,
then flip the flag to `true` once telemetry shows every active tenant
has published at least one signed version.

The SBOM path has no opt-out. Every publish writes a CycloneDX
document, even for unsigned versions. The document is part of the
permanent record alongside the `VersionRecord`.

## Cross-references

- [Operators: Security](Operators-Security) for the full security
  surface — request validation, rate limiting, secrets, and the
  egress allowlist that complement the signing story.
- [Reference: Schemas](Reference-Schemas) for the JSON Schema
  definitions of the `BundleSignature` and `TenantSigningKey`
  records, and the CycloneDX content type.
- [Managing Functions: Versioning and Aliases](Managing-Functions-Versioning-and-Aliases)
  for how a signed version interacts with the immutable-version,
  mutable-alias model.
- [Managing Functions: Packages](Managing-Functions-Packages) for
  the canonical bundle sha256 that the signature binds to.
- [Architecture](Operators-Architecture) for the invoker, which runs
  the signature re-verification.
- [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) for the audit envelope that
  captures every rotate, publish, and alias move.
