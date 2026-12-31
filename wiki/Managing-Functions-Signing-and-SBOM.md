# Managing Functions: Signing and SBOM

Sous can record two things with every version you publish:

- A **signature** shows that the holder of your tenant's key published these exact files with this exact configuration. It is optional unless your installation requires it.
- An **SBOM** (software bill of materials) lists the files in the version. Sous always creates it.

## Sign a version

1. Create a signing key for your tenant. The command writes the key pair to a file that only you can read, and prints the public half:

   ```bash
   cs signing-key rotate --out acme.key
   ```

2. Publish with the key. `cs fn deploy` accepts `--sign-key` too:

   ```bash
   cs publish reconcile ./reconcile --alias dev --invoke-http-roles cs:function:invoke:http --sign-key acme.key
   ```

3. Check that the version has a `signature` that names your key. Here the version is 1:

   ```bash
   cs fn versions reconcile 1 -o json
   ```

> **Warning:** Keep the key file safe. Sous stores only the public half, so it cannot give you the private key again. Anyone who has the file, and may publish, can sign versions as your tenant.

The Go, TypeScript and Rust SDKs can sign as well: see [Clients](Developers-Clients). To sign without the CLI or an SDK, see [The signed payload](#the-signed-payload).

### Functions with imports

The CLI and the SDKs cannot sign a function whose manifest declares `imports`. The publish adds files to the bundle, so its final digest is not known when the CLI signs. They refuse before they send anything.

To sign such a function with these tools, combine its dependencies into `function.js` and remove `imports` from the manifest. A client of your own can also sign the digest of the bundle with the imports already added.

## Require signatures

By default a publish without a signature succeeds, and the version has none. To refuse unsigned publishes, set this in the server's configuration:

```yaml
plugins:
  signing:
    required: true
```

| Publish | `required: false` (default) | `required: true` |
|---|---|---|
| Without a signature | Succeeds. The version has no signature | Fails with `CS_SIGNATURE_MISSING` |
| With a valid signature | Succeeds. The signature is stored | Succeeds. The signature is stored |
| With an invalid signature | Fails with `CS_SIGNATURE_INVALID` | Fails with `CS_SIGNATURE_INVALID` |

The setting applies to new publishes. Unsigned versions that already exist keep running.

To introduce signing, leave the setting at `false` while every tenant creates a key and starts to sign. Turn it on once every active tenant has published a signed version.

## Manage the keys

Each tenant has one **active** key, and only the active key can sign new versions. Sous also keeps the public half of every earlier key, to verify the versions it signed.

| Task | Command | REST route, under `/v1/tenants/{tenant}` | Action needed |
|---|---|---|---|
| Create or replace the active key | `cs signing-key rotate --out <file>` | `POST /signing-keys/rotate` | `cs:tenant:signing-key:rotate` |
| Show the active key's public half | `cs signing-key active` | `GET /signing-keys/active` | `cs:tenant:signing-key:read` |
| Revoke a key | `cs signing-key revoke <kid>` | `POST /signing-keys/{kid}:revoke` | `cs:tenant:signing-key:revoke` |

A key has a `kid` (its ID, such as `kid_0123456789ab`), an `algorithm` (always `ed25519`), a `public_key` and `created_at_ms`. A revoked key also has `revoked_at_ms`. The API returns only the active key, so keep the public half of each key yourself if you verify old signatures outside Sous.

### Rotate a key

`cs signing-key rotate` makes a new key active. After a rotation:

- a publish signed with the previous key fails with `CS_SIGNATURE_INVALID`;
- the versions the previous key signed keep running.

A rotation is therefore routine. You do not need to publish anything again.

### Revoke a key

Revoke a key when somebody else may have it. You can revoke the active key or an earlier one:

- Every version it signed stops running. Its calls fail with `CS_SIGNATURE_INVALID`.
- A publish signed with it fails with `400 CS_SIGNATURE_INVALID`.
- A revoked active key stays the active key, so you cannot publish signed versions until you rotate.

> **Warning:** You cannot undo a revocation.

The control plane's own process applies a revocation at once. Other processes apply it within `server.invocation_reads.cache_ttl_ms`, 1000 ms by default.

If a key leaked:

1. Rotate, so that you have a new active key. The leaked key can no longer publish.
2. Revoke the leaked key. This also stops any version that somebody else published with it.
3. Publish your functions again with the new key and move their aliases. `cs audit list --action function.publish` lists what was published.

To retire a key without stopping your functions, use another order: rotate, publish again, move the aliases, and revoke last.

## When Sous checks a signature

**At publish**, the control plane checks that the signature names the active key, that the key is not revoked, and that the signature matches the bundle and the configuration.

**When a signed version runs**, the invoker checks the stored signature again, with the key that signed it. The invoker remembers a signature that verified for `server.invocation_reads.cache_ttl_ms` (1000 ms by default), then checks it again. The run fails with `CS_SIGNATURE_INVALID` when:

- the bundle's digest or the configuration in the version's record changed;
- the key was revoked;
- the tenant has no key with that `kid`;
- the signature's algorithm is not `ed25519`.

A version without a signature runs without this check.

## What a signature protects

| Situation | What Sous does |
|---|---|
| Somebody publishes changed code or a changed manifest with your old signature | The digest differs, so the publish fails |
| Somebody reuses a signature for another function, or with other roles, limits, environment, capabilities or secrets | The signature covers all of these, so the publish fails |
| Somebody reuses a signature with the same function, files and configuration | The publish succeeds as a new version. What runs is the same, and the audit history records both publishes |
| Somebody replaces a bundle in storage | The invoker checks the digest of every bundle it reads, signed or not, and does not run one that does not match (`bundle sha mismatch`) |
| Somebody also changes the digest or the configuration in the version's record | A signed version fails with `CS_SIGNATURE_INVALID`. An unsigned one runs |

What it does not protect against:

- **Unsigned publishes.** Unless `plugins.signing.required` is `true`, an attacker who can publish leaves the signature out.
- **Moving an alias.** Aliases are not signed. An attacker who can move one can point it at an older signed version. Watch `function.alias.set` and `function.publish` in the [audit history](Enabled-Services-ledgerDB-Audit). The `resolved_version` of an activation shows which version ran.
- **An attacker who can write to all of CefasDB.** The public keys are in the same database and can be replaced too. Give access to CefasDB only to the Sous services: see [Security](Operators-Security).

## The signed payload

You need this section and the next only to write your own signer. The payload is these fields joined without separators:

```text
"cs.bundle.signature.v2\x00"                       (23 bytes, magic)
uint32_be(len(kid))          | kid                  (utf-8)
uint32_be(len(bundleSHA))    | bundleSHA            (sha256, 32 raw bytes)
uint32_be(len(tenant))       | tenant               (utf-8)
uint32_be(len(namespace))    | namespace            (utf-8)
uint32_be(len(function))     | function             (utf-8)
uint32_be(len(configDigest)) | configDigest         (sha256, 32 raw bytes)
```

- `kid` is the ID of the active key.
- `bundleSHA` is the SHA-256 of the version's bundle. Without `imports` in the manifest, it is the `sha256` that the draft upload returns. With `imports`, it is the digest of the bundle after they are added. See [Compute the digest yourself](Managing-Functions-Packages#compute-the-digest-yourself).
- `configDigest` is [the configuration digest](#the-configuration-digest).

Sign the payload with the Ed25519 private key. Send the result in a header of the publish request:

```text
X-CS-Signature: <kid>:<base64 of the 64-byte signature>
```

The base64 can be standard or URL-safe, with or without padding.

The signature does not cover:

- the version number, which the server assigns;
- the alias, in the publish or in a later move;
- the time. `signed_at_ms` in the version's record is the time at which the server verified the signature.

The signature covers `manifest.json` through the bundle's digest. Signatures of the earlier layout, `cs.bundle.signature.v1`, do not verify: publish those versions again.

## The configuration digest

`configDigest` is the SHA-256 of the version's configuration, written in one exact form called the **canonical form**.

### 1. Take the configuration the version is stored with

It is the `config` of your publish request, with what you left out filled in from the manifest:

| Field you leave out | Value from the manifest |
|---|---|
| `timeout_ms`, `memory_mb`, `max_concurrency` (or `0`) | `limits.timeoutMs`, `limits.memoryMb`, `limits.maxConcurrency` |
| `durability`, `logs`, `sampling` | The manifest's field of the same name |
| `capabilities` | The manifest's capabilities, in the form below |

The capabilities have this form. `invoke` is there only when the manifest lists functions under it, and `cadence` only when it lists domains:

```json
{
  "kv": {"prefixes": ["ctr:"], "ops": ["get", "set"]},
  "codeq": {"publish_topics": ["jobs.*"]},
  "http": {"allow_hosts": ["api.example.com"], "timeout_ms": 2500},
  "invoke": {"functions": ["charge"]},
  "cadence": {"domains": ["payments"]}
}
```

A request can leave `capabilities` out or repeat the manifest's. Both give the same digest. Any other value fails with `400 CS_VALIDATION_FAILED`.

The simplest way to sign is to send every field yourself: Sous then stores the configuration as you sent it. Reading the version returns the stored `config`.

### 2. Build the object

```text
{"authz": {"invoke_cadence_roles": [...], "invoke_http_roles": [...],
           "invoke_schedule_roles": [...]},
 "capabilities": {...}, "durability": "async", "env": {...},
 "logs": "live", "max_concurrency": n, "memory_mb": n,
 "sampling": {"head_per_minute": n, "mode": "...", "probability": n,
              "tail_on_error": b, "tail_on_slow_ms": n},
 "secrets": [...], "timeout_ms": n}
```

- Every member is present except `durability`, `logs` and `sampling`. A list or an object that is missing or `null` becomes `[]` or `{}`.
- `durability` is present only when it is `async`. Leave out the default, `sync`.
- `logs` is present only when it is `live`. Leave out the default, `end`.
- `sampling` is present only when the configuration has a sampling policy. It then has all five members, and the ones the policy leaves out are `0`, `""` or `false`.
- `capabilities` stays as it is, including any `null` inside it.

### 3. Serialize and hash it

Serialize the object with the JSON Canonicalization Scheme, [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785):

- no whitespace;
- the members of every object sorted by name, in UTF-16 code units;
- strings escaped and numbers written as JavaScript's `JSON.stringify` does.

Libraries for RFC 8785 exist for most languages. In JavaScript, sorting the keys of every object and calling `JSON.stringify` gives the same bytes, as long as no key is a decimal integer. `configDigest` is the SHA-256 of the result, as 32 raw bytes.

A later release can add a field to the canonical form. If a configuration that uses the field's default keeps its canonical form, the payload keeps its first line. Otherwise that line changes, so old and new signatures cannot be confused.

### Example to test your signer

This configuration:

```json
{"timeout_ms": 5000, "memory_mb": 128, "max_concurrency": 4,
 "env": {"MODE": "prod", "GREETING": "olá <world>"},
 "capabilities": {"kv": {"prefixes": ["ctr:"], "ops": ["get", "set"]},
                  "codeq": {"publish_topics": ["jobs.*"]},
                  "http": {"allow_hosts": ["api.example.com"], "timeout_ms": 2500}},
 "authz": {"invoke_http_roles": ["cs:function:invoke:http"]},
 "secrets": ["DB_URL=vault/payments#url"]}
```

has this canonical form:

```text
{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},"capabilities":{"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},"env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}
```

Use these inputs:

| Input | Value |
|---|---|
| Key ID | `kid_0123456789ab` |
| Ed25519 seed | 32 bytes of `0x01` |
| Bundle SHA-256 | `b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec` |
| Tenant, namespace, function | `acme-dev`, `payments`, `reconcile` |

You must get these results:

| Result | Value |
|---|---|
| Configuration digest | `acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177` |
| SHA-256 of the payload | `2a6f7b9fdd68d36b5f5d4c4b8430022197b16d77c5880be17266cce55f603d16` |

```text
X-CS-Signature: kid_0123456789ab:yB/TQJhpAsAK2HAHKKHuqJ+2Sxs/ZO/bYhNiewlMj1x9p8Sp7d2lPMyWglr+6soi5m+A4740m8xlnfxZTZsfAg==
```

The same configuration with one more field:

| Field added | Member in the canonical form | Its place | Configuration digest |
|---|---|---|---|
| `"durability": "async"` | `"durability":"async"` | Between `capabilities` and `env` | `e10af0b9b9e23cce1629a17bda3c1af587b5bf055a4655d7b71ab43238075b95` |
| `"logs": "live"` | `"logs":"live"` | Between `env` and `max_concurrency` | `830a13812e7a651fbf312ac254b51dc358a1af7610fb17e030430d6ea0ebe761` |
| `"sampling": {"mode": "tail", "tail_on_error": true, "tail_on_slow_ms": 250}` | `"sampling":{"head_per_minute":0,"mode":"tail","probability":0,"tail_on_error":true,"tail_on_slow_ms":250}` | Between `memory_mb` and `secrets` | `62a6123ad62829dd4d6d45ff5b7ea8cfd3fe72a94f7e9e711c64662523235220` |
| `"durability": "sync"` or `"logs": "end"` | None | | The digest of the first example |

## The SBOM

Every publish creates an SBOM, signed or not, and you cannot turn it off. If the SBOM cannot be built or stored, the publish fails and no version appears. The SBOM never changes after the publish.

### Read it

```bash
cs fn sbom reconcile 1
```

Or with the REST API, with the action `cs:function:read`:

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom
```

The response is CycloneDX 1.5 JSON, with the content type `application/vnd.cyclonedx+json; version=1.5`. You can give it to any tool that reads CycloneDX.

`404 CS_NOT_FOUND` means that the function or the version does not exist, or that the version has no stored SBOM. In the last case, publish again to get a version that has one.

### What it contains

| Part | Content |
|---|---|
| `metadata.component` | The version: tenant, namespace, function, number, and the bundle's SHA-256 |
| A `framework` component | The runtime, such as `cs-js` |
| One `file` component for each uploaded file | Its path, SHA-256 and size |
| `serialNumber` | Derived from the bundle's SHA-256, so versions with identical bundles have the same one |

Limits:

- **Imports.** The SBOM lists the files you uploaded. It does not list a dependency that an import fetched from a `url`, nor the `deps/` files or `import-map.json` that the publish adds.
- **Signature.** The SBOM does not say who signed the version. Read the version's `signature` for that.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `400 CS_SIGNATURE_MISSING` | The installation requires signatures, and the publish has none | Publish with `--sign-key` |
| `404 CS_SIGNATURE_KEY_NOT_FOUND` | You sent a signature, and the tenant has no key yet | Run `cs signing-key rotate --out <file>` and sign with the new key |
| `400 CS_SIGNATURE_INVALID` at publish: `the active key of the tenant is ...` | You signed with a key that a rotation replaced | Sign with the active key |
| `400 CS_SIGNATURE_INVALID` at publish: `... was revoked` | The active key is revoked | Rotate, and sign with the new key |
| `400 CS_SIGNATURE_INVALID` at publish: `the signature does not verify ...` | The signed digest, names or configuration are not those of the publish | Compare your signer with the [example](#example-to-test-your-signer) |
| `CS_SIGNATURE_INVALID` when the function runs | The key was revoked, or the version's record was changed | Publish again with the active key. If you did not revoke the key, find out who changed the record |

## Next steps

- [Signing key rotation](Operators-Administrative-Operations#signing-key-rotation): the procedure for operators.
- [Security](Operators-Security): the other protections of an installation.
- [Packages](Managing-Functions-Packages): what the bundle's digest covers.
- [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases): release and roll back signed versions.
- [Schemas](Reference-Schemas): the records of keys and signatures.
