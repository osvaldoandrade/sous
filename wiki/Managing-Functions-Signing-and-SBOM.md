# Managing Functions: Signing and SBOM

This document defines the supply-chain story for published function
versions. The platform ships two complementary primitives: an Ed25519
publish-time signature that binds the canonical bundle hash and the
configuration of the version to the tenant that produced them (E5.02),
and a CycloneDX 1.5 Software Bill of Materials emitted next to every
published version (E5.03). Together they answer two regulator-friendly
questions: "did the right party produce these bytes, to run this
way?" and "what is inside them?".

## Supply-chain story in two acts

At publish time, a tenant agent (a CI runner, `cs publish --sign-key`,
which signs with the Go SDK, or another client of the REST API) computes
the canonical bundle's
sha256 — see
[Managing Functions: Packages](Managing-Functions-Packages) — and the
digest of the configuration the version will run with, and signs both,
together with the tenant/namespace/function tuple and the id of the
key, with the tenant's active Ed25519 private key. The sha is that of
the bundle the version will hold: when the manifest declares `imports`,
the bundle after they were frozen into it, otherwise the draft's own
sha. The signature travels in the `X-CS-Signature` HTTP header on the
publish request, as `<kid>:<base64 signature>`. The control plane
checks that the header names the tenant's active key, verifies the
signature, and persists the result as part of the immutable
`VersionRecord`. See `internal/roles/control/signing_keys.go` and
`internal/signing/payload.go`.

Signing is optional unless the operator requires it: with
`plugins.signing.required: false`, the default in
`config.example.yaml`, a publish without the header succeeds and the
version has no signature. See [Configuration](#configuration).

Before every invocation, the invoker re-verifies the persisted
signature with the tenant's key that the signature names: the active
one, or one that a rotation replaced. A signature that no longer
verifies (because the record or its configuration was tampered with,
or the bytes were swapped out) fails the invocation with
`CS_SIGNATURE_INVALID`, and so does a signature whose key the tenant
revoked. A rotation does not: versions signed with an earlier key keep
running until the tenant revokes it. See `internal/app/invocation/signature.go`.

The publish also calls `buildSBOM` in `internal/app/publish/sbom.go`, which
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

The persisted `SigningKey` record (see `internal/domain/signing.go`)
captures `KID`, `Algorithm` (always `ed25519` in v0.1), `PublicKey`,
and `CreatedAtMS`. The `KID` is a short opaque identifier
(`kid_<12 hex chars>`) that the signer puts in `X-CS-Signature` and
that signature records keep, to point back at the key that produced
them.

### Rotation

A second `rotate` call replaces the active key. There is one active
key per tenant at any moment, and only the active key signs new
versions: a publish whose header names another key fails with
`CS_SIGNATURE_INVALID`. The key that was replaced is not dropped. The
store keeps every public key the tenant had, by its `KID`
(`GetSigningKeyByKID`; in CefasDB a `signing-keys/<kid>` row next to
the active `signing-key` row in the tenant's partition, written in the
same batch). A version records the `KID` of the key that signed it,
and the invoker verifies it with that key, so a rotation leaves every
published version running.

### Revocation

A rotation is not a revocation: after it, the previous private key can
no longer publish, but the versions it signed keep verifying.
`POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke` (action
`cs:tenant:signing-key:revoke`) revokes a key, the active one or one a
rotation replaced, for good:

- every version it signed fails the verification before every
  invocation with `CS_SIGNATURE_INVALID` ("the signing key ... was
  revoked");
- a publish signed with it is refused with `400 CS_SIGNATURE_INVALID`;
- a revoked active key stays active, revoked, until the tenant rotates.

The store marks the key with `revoked_at_ms` in its `signing-keys/<kid>`
row and, for the active key, in the `signing-key` row too, with a
conditional write, so that a rotation that runs at the same time does not
undo it; the invoker reads that row before every invocation anyway, so the
revocation costs no read. Revoking a revoked key keeps the time of its
first revocation, and nothing takes a revocation back. The first one is
audited as `tenant.signing_key.revoke`. The answer is the public half of
the key with `revoked_at_ms`.

To retire a key without stopping what it published, publish the
functions again with the new key and move their aliases first, then
revoke it. Tenants that want the signing-key axis to follow a trust
axis (a CI signer and everything it published) can still provision
separate tenants for those identities.

### Reading the active key

`GET /v1/tenants/{tenant}/signing-keys/active` returns the public-key
metadata (no private material). The handler (`getActiveSigningKey` in
`internal/roles/control/signing_keys.go`) is read-only and accepts the
`cs:tenant:signing-key:read` action. External verification tools that
want to validate a Sous-produced signature offline pull the public key
from this endpoint and then run the same `signing.Verify` routine
locally. The endpoint returns the active key only; the earlier keys
are read by the invoker, not through the API.

## The signed payload

The signature covers a byte payload derived from the id of the key,
the bundle hash, the (tenant, namespace, function) tuple and the
digest of the version's configuration. The exact layout lives in
`internal/signing/payload.go` (`signing.Payload`): a concatenation,
without separators, of

```
"cs.bundle.signature.v2\x00"                       (23 bytes, magic)
uint32_be(len(kid))          | kid                  (utf-8)
uint32_be(len(bundleSHA))    | bundleSHA            (sha256, 32 raw bytes)
uint32_be(len(tenant))       | tenant               (utf-8)
uint32_be(len(namespace))    | namespace            (utf-8)
uint32_be(len(function))     | function             (utf-8)
uint32_be(len(configDigest)) | configDigest         (sha256, 32 raw bytes)
```

`X-CS-Signature` carries `<kid>:<signature>`: the `kid` of the
tenant's active key, a colon, and the 64-byte Ed25519 signature of the
payload in standard or URL-safe base64, with or without padding
(`signing.Header`, `signing.ParseHeader`).

### The configuration digest

`configDigest` is the SHA-256 of the canonical form of the
configuration the version is stored with (`signing.ConfigDigest`).
That is the `config` of the publish request with the manifest's
defaults filled in: a `timeout_ms`, `memory_mb` or `max_concurrency`
left at `0` takes `limits.timeoutMs`, `limits.memoryMb` or
`limits.maxConcurrency` of the manifest, `capabilities` are always
the manifest's capabilities as the object
`{"kv": {"prefixes": [...], "ops": [...]}, "codeq": {"publish_topics": [...]}, "http": {"allow_hosts": [...], "timeout_ms": n}}`,
with `"invoke": {"functions": [...]}` when the manifest lists functions
under it, a `durability` or `logs` left out takes the `durability` or `logs` of
the manifest, and a `sampling` left out the `sampling` of the manifest, as
`{"mode", "head_per_minute", "tail_on_error", "tail_on_slow_ms", "probability"}`.
A request may leave `capabilities` out or repeat the
manifest's; any other value is refused with `400 CS_VALIDATION_FAILED`
before the signature is checked. Since the canonical form does not
depend on the Go or JSON types of numbers and lists, a request that
repeats the manifest's capabilities and one that leaves them out are
stored, and verified, with the same digest.
It is the `config` that reading the version returns afterwards. The
simplest way to sign is to send every field: the version is then
stored with the configuration as sent.

The canonical form is this JSON object, with every member present but
`durability`, `logs` and `sampling`:

```
{"authz": {"invoke_cadence_roles": [...], "invoke_http_roles": [...],
           "invoke_schedule_roles": [...]},
 "capabilities": {...}, "durability": "async", "env": {...},
 "logs": "live", "max_concurrency": n, "memory_mb": n,
 "sampling": {"head_per_minute": n, "mode": "...", "probability": n,
              "tail_on_error": b, "tail_on_slow_ms": n},
 "secrets": [...], "timeout_ms": n}
```

A list or an object the configuration leaves out, or sets to `null`,
is empty (`[]` or `{}`). `durability` is there only when it is not the
default: a configuration whose durability is `sync`, named or left
out, has no member for it, and so the bytes it had before versions had
a durability. In the same way `logs` is there only when it is `live`.
`sampling` is there only when the configuration has a
sampling policy, and then with all five members, those the policy
leaves out at `0`, `""` or `false`: a configuration without one has the
bytes it had before versions had a sampling policy. The capabilities are taken as they are,
`null` values inside them included. The object is serialized with the
JSON Canonicalization Scheme of [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785):
no whitespace; the members of every object sorted by their names in
UTF-16 code units; strings escaped as ECMAScript's `JSON.stringify`
escapes them; numbers written as ECMAScript writes a double. Libraries
that implement RFC 8785 exist for most languages; in JavaScript,
sorting the keys of every object and calling `JSON.stringify` gives the
same bytes when no key is a decimal integer. A field added to the
configuration in a later release is added to the canonical form. When
the field's default leaves the form as it was, as `durability` and
`logs` and `sampling` do,
the magic stays: a configuration with the default has the bytes it
had, and one without it has a member no earlier form had. Otherwise
the magic of the payload changes.

An example, which `internal/signing` tests pin. The configuration

```json
{"timeout_ms": 5000, "memory_mb": 128, "max_concurrency": 4,
 "env": {"MODE": "prod", "GREETING": "olá <world>"},
 "capabilities": {"kv": {"prefixes": ["ctr:"], "ops": ["get", "set"]},
                  "codeq": {"publish_topics": ["jobs.*"]},
                  "http": {"allow_hosts": ["api.example.com"], "timeout_ms": 2500}},
 "authz": {"invoke_http_roles": ["cs:function:invoke:http"]},
 "secrets": ["DB_URL=vault/payments#url"]}
```

has the canonical form

```
{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},"capabilities":{"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},"env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}
```

and the digest `acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177`.
With the key `kid_0123456789ab` whose Ed25519 seed is 32 bytes of
`0x01`, the bundle sha256
`b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec`, the
tenant `acme-dev`, the namespace `payments` and the function
`reconcile`, the payload has the sha256
`2a6f7b9fdd68d36b5f5d4c4b8430022197b16d77c5880be17266cce55f603d16` and
the header is

```
X-CS-Signature: kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg==
```

The same configuration with `"durability": "async"` has the member
`"durability":"async"` between `capabilities` and `env` in its
canonical form, and the digest
`e10af0b9b9e23cce1629a17bda3c1af587b5bf055a4655d7b71ab43238075b95`,
which the SDKs pin as well; with `"durability": "sync"` it has the
form and the digest above. With
`"sampling": {"mode": "tail", "tail_on_error": true, "tail_on_slow_ms": 250}`
it has the member
`"sampling":{"head_per_minute":0,"mode":"tail","probability":0,"tail_on_error":true,"tail_on_slow_ms":250}`
between `memory_mb` and `secrets`, and the digest
`62a6123ad62829dd4d6d45ff5b7ea8cfd3fe72a94f7e9e711c64662523235220`,
which the SDKs pin as well. With `"logs": "live"` it has the member
`"logs":"live"` between `env` and `max_concurrency`, and the digest
`830a13812e7a651fbf312ac254b51dc358a1af7610fb17e030430d6ea0ebe761`,
pinned by the SDKs too; with `"logs": "end"` it has the form and the
digest above.

### What is signed

- The 23-byte magic prefix anchors the layout. A new layout gets a
  new magic prefix, so a signature made for one layout never verifies
  under another. Signatures of the earlier layout,
  `cs.bundle.signature.v1`, which covered no configuration and no key
  id, no longer verify: a version published with one fails with
  `CS_SIGNATURE_INVALID` until it is published again.
- The `kid` binds the signature to the key that made it, which is the
  key the invoker verifies it with.
- The canonical bundle sha256 binds the signature to exactly the
  bytes that produced the hash. A tampered bundle produces a
  different hash and therefore a different payload, which fails
  verification.
- The tenant, namespace, and function strings prevent
  cross-resource replay. A signature stamped for
  `t_acme/payments/reconcile` cannot be replayed against
  `t_acme/payments/refund` — the payload differs, so the signature
  does not verify.
- The configuration digest binds the signature to how the version
  runs: its limits, the roles that may invoke it, its environment,
  capabilities and secret references. A captured `X-CS-Signature`
  cannot publish the same bundle with another configuration, and a
  configuration changed in storage no longer verifies.

### What is not signed

- The agent's wall-clock `SignedAt`. The `BundleSignature` record
  carries `signed_at_ms` for informational use, but the payload omits
  it. Clock skew between a developer's laptop, a CI runner, and the
  control plane therefore never invalidates a signature.
- The monotonic `version` integer. It is allocated server-side when
  the publish runs, so the signer cannot know it.
- The alias of the publish request. Moving an alias is not signed,
  with `alias` on the publish or with `PUT .../aliases/{alias}`.
- The manifest JSON on its own. The signature covers the canonical
  bundle's sha256, which already covers every byte of every file in the
  bundle — including `manifest.json`. Signing the manifest
  separately would either be redundant or would create a second
  attack surface (a signed manifest that disagreed with the signed
  bundle).

### Why detached

The signature is stored as a separate `BundleSignature` record
(`internal/domain/signing.go`) rather than embedded in the bundle bytes.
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
4. The helper loads the tenant's key with the signature's `KID` via
   `signing.LoadTenantKey`: the active key or one a rotation
   replaced. A key the tenant never had fails with
   `CS_SIGNATURE_INVALID` ("this signed bundle cannot be trusted
   right now"), and so does a key the tenant revoked.
5. The payload is recomputed from the `KID`, the persisted sha256, the
   request tuple and the digest of the persisted configuration.
6. `signing.Verify` runs the Ed25519 verification. A `false`
   return fails the invocation with `CS_SIGNATURE_INVALID`.

The invoker caches the bytes of a bundle by their sha256, so a bundle
it has already read and checked is not read again. The version record
and the tenant's key are not cached: both are read from CefasDB
for every invocation.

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
(`buildSBOM` in `internal/app/publish/sbom.go`) populates the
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

`buildSBOM` in `internal/app/publish/sbom.go` runs before the version is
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

A missing version returns `404 CS_NOT_FOUND` ("sbom not
found") rather than a synthesised empty body. A version that exists
but has no SBOM stored gets the same answer, so the endpoint does not
tell "this version predates SBOM emission" (re-publish to backfill)
from "this version does not exist" (the caller has the wrong ref).

## Threat model

The signing and SBOM machinery defends against five specific failure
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

### Replayed signatures

A signature that one publish carried does not publish anything else.
The payload names the bundle, the function and the configuration, so
the same header on a publish of the same bundle with wider roles,
another environment, other capabilities or other limits fails with
`CS_SIGNATURE_INVALID`. It can publish the same bundle with the same
configuration again, as a new version, which changes nothing that
runs; the audit ledger records both publishes.

### Key compromise

If a tenant's private key leaks, the holder can sign arbitrary
bundles against the tenant's namespaces. The defensive move is a
key rotation: a fresh `rotate` call replaces the active public key,
and the leaked private key can no longer publish, because a publish
must be signed with the active key.

The versions that were published under the compromised key keep
running: the invoker verifies each one with the key that signed it.
That is the trade a rotation makes for continuity — a rotation is
routine and costs no re-publish — and it means a rotation does not undo
what the leaked key published. Revoke the leaked key: every version it
signed stops running, whoever published it. Then publish the legitimate
functions again with the new key and move their aliases (the audit
ledger lists every `function.publish`); see [Revocation](#revocation).

### Rollback attacks

A rollback attack swaps a current bundle for an older, vulnerable
bundle that the same key once signed. Sous mitigates this in two
ways. The version number is monotonic and operator-visible, so a
suspicious downgrade is detectable from the audit ledger. The
content-address (sha256) of the deployed version is on every
activation log, so a forensic comparison against the supposed-current
version is a single grep.

The payload does not include the version number, which the signer
cannot know, so a signature is replayable across versions of the same
function — a signature produced yesterday publishes the same bytes
with the same configuration today. The cost of this is small because
the bytes and the configuration are unchanged; the audit ledger still
records two distinct publish events.

### Tampered storage

If someone swapped a version's bundle bytes in CefasDB, the sha256 stored
on the `VersionRecord` would give it away: the invoker recomputes the
sha256 of every bundle it reads from storage and rejects a mismatch
("bundle sha mismatch"). A bundle that is already in the invoker's
cache was checked when it was read, and is found there by the sha256
on the record, so swapped bytes in storage never reach it. If the sha256 on the record was changed as well, or
the configuration of the version, the signature of a signed version no
longer verifies (`CS_SIGNATURE_INVALID`).

These checks do not protect against an attacker who can write to every
record, because the tenant's public keys are stored in the same
database and can be replaced too. Access to CefasDB has to be restricted to the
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
  `CS_SIGNATURE_KEY_NOT_FOUND`, whatever `required` says. After that,
  a signed publish names the active key; a header without a key id,
  or with the id of a key that a rotation replaced, fails with
  `CS_SIGNATURE_INVALID`.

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
