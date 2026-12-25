# Developers: Using Sous

A developer who has never touched Sous before tends to ask the same opening questions: where does a function live, who is allowed to invoke it, and how does the platform decide which version actually runs when a request shows up.

Those three questions map cleanly onto three concepts the platform makes explicit — the resource address, the principal, and the alias — and the rest of the developer experience is built on top of them.

This page explains the mental model. It does not enumerate every CLI flag, every REST verb, or every header on the HTTP invoke endpoint; the canonical references for those are [Developers CLI](Developers-CLI), [Developers REST API](Developers-REST-API), and [HTTP Invoke Path](Event-Sources-HTTP).

What this page does is give a developer the lens through which those references make sense.

## The addressing model

Every artifact in Sous lives under a hierarchical path that mirrors how teams already think about service ownership. Reading from the root toward the leaves:

- `/v1/tenants/{tenant}` identifies a billing and isolation boundary. Tenants are issued by Tikti and never assigned by Sous itself.
- `/v1/tenants/{tenant}/namespaces/{namespace}` groups related functions under a name the team chose (`payments`, `growth`, `internal-tools`). Namespaces have no implicit hierarchy; they are flat under their tenant.
- `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{function}` is the function record. A function is a long-lived logical name whose body — code, manifest, limits — is replaced by publishing a new version.
- `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{function}/versions/{n}` is an immutable published artifact. Once `n` exists, its code and `manifest.json` cannot be modified. There is no route that reads a version by number: reading the function returns its latest version, and `.../versions/{n}/sbom` returns the SBOM of version `n`.
- `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{function}/aliases/{alias}` is a mutable pointer to a version. Production traffic typically targets aliases like `prod` or `staging`, not raw version numbers.
- `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{function}/draft` is the transient upload bucket. Drafts have a TTL configured by `cs_control.limits.draft_ttl_seconds` in `config.example.yaml`; once promoted to a version they are marked as consumed and expire.

The HTTP invoke path uses a slightly different prefix that omits the lifecycle verbs and exposes only the public surface: `/v1/web/{tenant}/{namespace}/{function}/{ref}`, where `ref` is either an alias or a numeric version.

This is the surface served by the HTTP gateway, the `gateway` role of `cs-server`. It is defined in `internal/roles/gateway/main.go` and described in [HTTP](Event-Sources-HTTP).

Two consequences follow from this layout.

First, the tenant boundary is part of every URL, so an authorization mistake at the gateway cannot silently leak across tenants — the address itself disagrees with the principal.

Second, because aliases are versioned pointers rather than copy-on-write clones, a rollback is a single PUT against the alias resource, not a re-upload or a redeploy.

## Identities come from Tikti

Sous never issues credentials. Every principal that calls a control-plane endpoint or an invoke endpoint carries an access token from Tikti, which the server verifies with Tikti's published signing keys.

The claims are documented in [IAM with Tikti](Enabled-Services-Tikti-IAM), but the load-bearing fields of the resulting principal are simple:

- `sub` — the subject identifier that ends up on every activation record for audit.
- `tenant` — the tenant the principal belongs to; it must match the `{tenant}` segment of the request URL.
- `roles[]` — the role names the principal carries: the scopes of the token and the entries of its `roles` claim. For a token of an API key these are actions such as `cs:function:invoke:http`. The service principals that schedules and the Cadence poller invoke as carry fixed roles (`role:worker`, `role:cadence`).

### The CLI surface

`cs auth login` exchanges a Tikti API key of the tenant for an access token, asks the control plane whether it accepts that token, and then stores the profile: the API URL and the tenant in `config.json`, the token and the key in `credentials.json`, both under the user's configuration directory, `$XDG_CONFIG_HOME/sous/` on Linux. Every subsequent `cs` invocation builds its request URL from the stored tenant and attaches the stored token as a `Bearer` header. A token of an API key lasts ten minutes; the CLI replaces one that is about to expire before it sends a request.

The CLI does not verify the token. The control plane does, and the tenant the CLI stores is the one the control plane read from the token. The CLI is in `internal/cli`, a shell over the Go SDK in `client`, and keeps its profiles with `internal/cli/profile`.

### The REST surface

The control plane verifies the token of every request before touching the database. The action map (`cs:function:publish`, `cs:function:alias:set`, and so on) is enumerated under [IAM with Tikti](Enabled-Services-Tikti-IAM).

If the token is missing, invalid or expired, the control plane refuses the request with a `CS_AUTHN_*` code (HTTP 401); if it is valid but the principal's roles do not authorize the action, the control plane refuses with `CS_AUTHZ_DENIED` (HTTP 403).

### The HTTP invoke surface

The HTTP gateway validates the same token, then checks that the principal's roles intersect the function version's `authz.invoke_http_roles[]` allowlist before it hands the invocation to an invoker.

A version published with an empty HTTP role allowlist is unreachable through the gateway by design; this is documented under [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

A developer who keeps the addressing model and the principal model side by side will find very few authorization surprises. If a request is refused with a `CS_AUTHZ_*` code (HTTP 403), the code says which of three it is: `CS_AUTHZ_RESOURCE_MISMATCH` for a tenant in the URL that is not the token's, `CS_AUTHZ_DENIED` for an action the token does not grant, or for a worker binding of a Cadence domain that the tenant does not own, and `CS_AUTHZ_ROLE_MISSING` for a caller that holds none of the roles on the version's allowlist.

## Choosing a namespace

A namespace is a soft grouping that helps a team navigate its own functions. Quotas are not kept per namespace: the limits of the gateway and the invoker are per tenant and per function (described under [Capacity and Limits](Operators-Capacity-and-Limits)). Sous does not enforce any opinion about how namespaces map to teams, environments, or deployment units; the convention is whatever the tenant agrees on internally.

A common pattern is one namespace per bounded context (`payments`, `notifications`, `audit`) with environments distinguished by alias (`reconcile@staging`, `reconcile@prod`).

Another pattern is one namespace per environment (`payments-dev`, `payments-prod`) with aliases reserved for canary slicing. Either pattern works, because Sous treats the namespace segment as opaque after authorization is resolved.

The CLI default namespace is `default`. A developer can override it on any subcommand with `--namespace <name>` or by exporting it into a shell alias.

## Publishing a draft

The lifecycle a developer walks every time they ship a change is the same: draft, publish, alias.

### Drafts are temporary

A **draft** is a temporary upload pinned to a function name. `cs publish <name> .` first reads `manifest.json` and the entry file of the runtime the manifest names (`function.js`, `function.py` or `module.wasm`) from the current directory, base64-encodes the files, and PUTs them to `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/draft`.

The control plane computes a canonical bundle hash, stores the draft, and returns a draft identifier of the shape `drf_...`. The manifest is validated when the draft is published.

Another upload against the same function creates another draft with its own identifier. Drafts that are never promoted expire silently after `draft_ttl_seconds`.

### Versions are immutable

A **version** is an immutable artifact produced by promoting a draft. `cs publish <name> .` --timeout-ms 3000 --memory-mb 64 --invoke-http-roles cs:function:invoke:http` materialises a version record with the timeout, memory, and role allowlists embedded.

Once the version exists, its content is frozen; any change requires a new version, which produces a new monotonically increasing version number. Reading the function returns the latest published version and the aliases.

### Aliases are mutable pointers

An **alias** is a mutable pointer from a name like `prod` to a version number. `cs alias set <name> prod 17` points `prod` at version 17.

Traffic that targeted `reconcile@prod` resolves to version 17 from that point forward: at once in the `cs-server` process that moved the alias, and within `server.invocation_reads.cache_ttl_ms` (1 s by default) in the others. Aliases are the platform's promotion primitive: rollouts, rollbacks, and canary patterns are all expressed by moving aliases, not by re-uploading code.

The state machine that governs these transitions is described under [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias), and the schema of `VersionConfig` (timeouts, memory, capabilities, allowlists) is enumerated under [Schemas](Reference-Schemas).

## Promoting through aliases

Because aliases are first-class resources rather than mutable copies of a version, promotion has a precise shape. A developer who wants to ship version 18 to production typically does it in two PUTs:

1. `cs alias set <name> staging 18` makes the new code reachable through any trigger pinned to the `staging` alias.
2. After verification, `cs alias set <name> prod 18` cuts production traffic over.

Rollback is the inverse PUT — `cs alias set <name> prod 17` — and is instantaneous in the sense that the gateway resolves alias-to-version on every invocation, by reading the alias record.

Schedule and Cadence triggers can be pinned to either an alias or a specific version. A schedule pinned to an alias follows promotions automatically; a schedule pinned to a version is locked. See [Schedule](Event-Sources-Schedule) and [Cadence Activities](Event-Sources-Cadence-Activities) for the trade-offs.

## What happens when the same identity hits three surfaces

A developer who walks the same function through three trigger paths sees the platform enforce identity consistently in each.

### HTTP invoke

The HTTP gateway verifies the bearer token, builds a principal from its claims, and checks `authz.invoke_http_roles[]` on the version. It then hands the request straight to an invoker and waits for the outcome: the caller waits, so nothing is queued.

The activation record records the trigger source (the request path). It does not record the principal.

### CLI invoke

`cs invoke <function>@<alias>` posts to `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke` on the control plane. The control plane enforces `cs:function:invoke:api`, resolves the alias, and checks `authz.invoke_http_roles[]` on the version. In sync mode, the default, it hands the request straight to an invoker and answers with the outcome. With `--mode async` it puts the request on the `cs.invoke` queue and answers `202` with the activation ID; an invoker takes it from there.

The function sees the CLI principal verbatim in `ctx.principal`, including the `sub` and `roles[]` from the token of the CLI's session. After a login with an API key the `sub` is `apikey:<key id>`. The activation record keeps the trigger, not the principal.

### Schedule invoke

When a schedule fires, codeQ puts a tick on the installation's queue, and the invoker that takes the tick runs the function as the schedules' own service principal, `sp:cs-scheduler` with the roles `role:worker` and `sp:cs-scheduler`. The version's `authz.invoke_schedule_roles[]` allowlist must include one of those roles; a tick for a version that does not allow them is answered as skipped and the function does not run.

The activation records the schedule and the tick (`schedule_name`, `tick_id`) as the trigger source, not the human who created the schedule. Who configured the trigger is in the audit stream (`schedule.create`); what fired it is on the activation.

In all three cases the activation record — read by its id through the `/v1/tenants/{tenant}/activations/{id}` endpoint, with its log through `cs logs <id>` — captures the same fields, so an operator chasing a bug does not need to know which surface produced the request to read its outcome. The activation model is documented in detail under [Functions: the activation](Programming-Model-Functions#the-activation-the-durable-record).

## The lifecycle of a Sous user

It is useful to walk through the experience of an engineer who joins a team that already runs Sous in production. The path is the same regardless of whether the user is human or an agent, and it touches every concept the previous sections introduced.

### Day one: receiving an API key

Someone with administrative access to the tenant in Tikti — typically the platform team — creates an API key for the new user: a key of the right tenant, for the audience of the Sous installation, whose scopes are the actions the user may perform. [Tikti IAM](Enabled-Services-Tikti-IAM) describes how. The key has an expiry date, and an administrator can revoke it in Tikti before that.

The new user receives two values: the control-plane URL and the API key. There is no tenant identifier to hand over, because a key belongs to exactly one tenant, and no bearer token, because the CLI obtains its tokens with the key.

### Day one: configuring the CLI

The user runs `cs auth login --api-url <url>` and enters the key at the prompt, or names a file that holds it with `--credential-file <file>`. The CLI asks the control plane where Tikti is, exchanges the key for an access token, asks the control plane whether it accepts the token, and writes the profile under the platform's standard config directory. From that point forward, every CLI invocation uses the stored profile without further prompting, and the CLI renews the token when it is about to expire.

`cs auth whoami` is the quickest way to confirm the login: it prints the subject, the tenant and the actions that the control plane reads from the token.

### Day one: picking a namespace

Before publishing anything, the user decides which namespace the new function belongs in. Most teams have a convention; new users typically inherit it. The CLI accepts `--namespace` on every subcommand, and the default value `default` works for ad-hoc experimentation.

### Day two: drafting and publishing

The user scaffolds a function with `cs fn init <name>`, edits `function.js` and `manifest.json`, and iterates locally with `cs fn test`. Each loop is offline; no server is involved. A function that keeps keys or publishes messages runs the same loop with `--stack`, against the storage and the queue of a stack of the user's own.

When the function behaves, the user uploads it and publishes the draft with `cs publish`, and points an alias at the new version with `cs alias set`.

### Day two: invoking the function

The user can invoke the function through any trigger surface the version's allowlists permit. The most direct is HTTP: a `curl` against `/v1/web/{tenant}/{namespace}/{function}/{alias}` answers with the function's response. The gateway does not return the activation ID; `cs invoke <name>@<alias>` does.

`cs logs <id>` prints the activation's logs; `GET /v1/tenants/{tenant}/activations/{id}` returns its status, result and error.

### Day three: promoting through aliases

Once the user is confident in the function, they typically wire it into the team's promotion process. The convention is that a `staging` alias rolls forward continuously while `prod` rolls forward after some verification window.

Both promotions are single PUTs on the alias resource. Rollback is the inverse PUT and is instantaneous from the gateway's perspective.

### Day four: observing activations

The activation record is the unit of audit and the unit of debugging. Every invocation produces one, and every trigger family populates the same fields.

A user who needs to investigate a failed invocation reads the activation by ID. The ID comes from the caller (`cs invoke` prints it), from the activation tree of a parent activation, or from the list of the finished activations of the function, newest first (`GET /v1/tenants/{tenant}/activations?namespace=<ns>&function=<name>&status=error`), and the recent traffic of a function shows in the metrics (`cs_invocations_total` by function, trigger and status). Reading an activation is documented in [Functions: the activation](Programming-Model-Functions#the-activation-the-durable-record).

## Where to go next

A developer who has internalised the addressing model and identity flow is ready to publish a function end-to-end. The walkthrough is in [Developers Getting Started](Developers-Getting-Started).

The complete CLI surface is enumerated in [Developers CLI](Developers-CLI), and the REST contract is enumerated in [Developers REST API](Developers-REST-API). Authorization is detailed in [IAM with Tikti](Enabled-Services-Tikti-IAM).
