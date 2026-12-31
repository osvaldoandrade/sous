# Developers: Using Sous

Three questions come up the first time you use Sous: where does a function live, who may call it, and which version runs? The answers are its address, the caller's identity and the alias. Read this page before or right after your first publish in [Getting Started](Developers-Getting-Started).

## The model in one example

```bash
cs fn deploy reconcile --alias staging --invoke-http-roles cs:function:invoke:api
cs invoke reconcile@staging --data '{"order_id":"o_42"}'
cs alias set reconcile prod 1
```

1. The first command publishes the directory `reconcile` as **version** 1 of the **function** `reconcile`, and points the **alias** `staging` at it. It also says which role may call the version.
2. The second calls whatever version `staging` points at. Sous records the run as an **activation**: its status, its result and its log.
3. The third releases version 1 to production, by pointing `prod` at it. Nothing is uploaded again.

## Where a function lives

Every function belongs to a **tenant** and a **namespace**, and its URL names both. A tenant is the owner and the isolation boundary. Tikti creates tenants; Sous does not. A namespace groups the tenant's functions under a name you choose.

These paths start with `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{function}`:

| Path | What it is |
|---|---|
| (the path itself) | The function. Reading it returns its latest version and its aliases |
| `/draft` | Where you upload a draft |
| `/versions/{n}` | Version `n`. It never changes |
| `/versions/{n}/sbom` | The version's SBOM, the list of what its bundle holds |
| `/aliases/{alias}` | An alias: a pointer to a version, which you can move |

You call a function over HTTP at a shorter address, on the HTTP gateway:

```text
/v1/web/{tenant}/{namespace}/{function}/{ref}
```

`{ref}` is an alias or a version number. [HTTP](Event-Sources-HTTP) describes this route, and [REST API](Developers-REST-API) all the others.

### Choose a namespace

Namespaces are flat, and Sous gives their names no meaning. Two layouts are common:

- **One per area of the product:** `payments`, `notifications`, with the environment in the alias: `reconcile@staging`, `reconcile@prod`.
- **One per environment:** `payments-dev`, `payments-prod`, with aliases left for trying new versions.

A name has 3 to 64 characters: lowercase letters, digits, `_` and `-`, starting with a letter. The CLI uses `default` unless you pass `--namespace <name>` or set `CS_NAMESPACE`. Limits apply per tenant and per function, not per namespace: see [Capacity and Limits](Operators-Capacity-and-Limits).

## Who may call it

Every request carries an access token from [Tikti](Enabled-Services-Tikti-IAM). Sous verifies it and reads the caller, the **principal**, from it:

| Field | What it is |
|---|---|
| `sub` | Who the caller is. For an API key it is `apikey:<key id>` |
| `tenant` | The caller's tenant. It must be the tenant in the URL |
| `roles[]` | The token's scopes and the entries of its `roles` claim. For an API key these are actions such as `cs:function:invoke:http` |

A call to a function passes three checks:

1. The tenant in the URL is the token's tenant.
2. The token grants the action: `cs:function:invoke:http` on the gateway, `cs:function:invoke:api` on the control plane.
3. The caller has one of the roles in the version's `authz.invoke_http_roles[]`. A version published without any accepts nobody.

Requests that manage functions pass the first two, each with its own action, such as `cs:function:publish` or `cs:function:alias:set`. [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) explains the role lists.

When Sous refuses a request, the code says which check failed:

| Response | Cause |
|---|---|
| `401 CS_AUTHN_*` | The token is missing, invalid or expired |
| `403 CS_AUTHZ_RESOURCE_MISMATCH` | The URL names a tenant that is not the token's |
| `403 CS_AUTHZ_DENIED` | The token does not grant the action. Also: a worker binding or a manifest names a Cadence domain that the tenant does not own |
| `403 CS_AUTHZ_ROLE_MISSING` | The caller has none of the roles the version lists |

### What each trigger does with the caller

| Trigger | Runs as | Role list of the version | Path |
|---|---|---|---|
| HTTP request to the gateway | The caller | `authz.invoke_http_roles[]` | Straight to an invoker; the caller waits |
| `cs invoke` | The caller | `authz.invoke_http_roles[]` | Straight to an invoker; the caller waits |
| `cs invoke --async` | The caller | `authz.invoke_http_roles[]` | Queued on `cs.invoke`; returns `202` with the activation ID |
| Schedule | `sp:cs-scheduler`, with the roles `role:worker` and `sp:cs-scheduler` | `authz.invoke_schedule_roles[]` | codeQ queues each tick; an invoker takes it |

The function reads the caller's `sub` and roles in `ctx.principal`. When a schedule calls a version that does not allow it, the tick is skipped and the function does not run.

Cadence tasks use `authz.invoke_cadence_roles[]` and the role `role:cadence`: see [Cadence Activities](Event-Sources-Cadence-Activities).

## Which version runs

You release every change in the same three steps: draft, version, alias.

### Draft

A **draft** is a temporary upload of the function's files: `manifest.json`, the entry file of its runtime (`function.js`, `function.py` or `module.wasm`) and the files its imports name. Sous gives it an ID, `drf_...`, and the hash of its content. It checks the manifest when you publish the draft, not when you upload it.

Each upload creates another draft. A draft expires after `cs_control.limits.draft_ttl_seconds`, 24 hours by default.

### Version

A **version** is a published draft, with its limits, role lists, variables and the names of its secrets. It never changes. To change anything, publish again; the number goes up by itself.

```bash
cs publish reconcile . --timeout-ms 3000 --memory-mb 64 --invoke-http-roles cs:function:invoke:http
```

`cs publish` uploads the draft and publishes it. [Schemas](Reference-Schemas) lists every setting of a version.

### Alias

An **alias** is a name that points at one version. Let your callers use an alias, not a number, so that you can change what they run:

```bash
cs alias set reconcile staging 18   # try version 18
cs alias set reconcile prod 18      # release it
cs alias set reconcile prod 17      # roll back
```

A move takes effect at once in the `cs-server` process that made it. Other processes see it within `server.invocation_reads.cache_ttl_ms`, 1 second by default.

A schedule or a Cadence binding can name either. One that names an alias follows your releases. One that names a version always runs that version.

[Promote Through Aliases](Tutorial-Promote-Through-Aliases) is a full walkthrough, and [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias) has the exact rules.

## What happened in a run

Every run leaves an **activation**, with the same fields whatever started it: the function and version, the status, the result or the error, the times, and the trigger. The trigger's source holds the request path of an HTTP or API call, or the `schedule_name` and `tick_id` of a schedule.

The activation does not record who called. Changes to functions and triggers, such as `schedule.create`, are in the [audit history](Operators-Security#audit) with who made them.

To find an activation:

| You have | Run |
|---|---|
| Its ID, which `cs invoke` prints | `cs activation get <id>`, and `cs logs <id>` for its log |
| The function's name | `cs activation list --function <name> --status error`, newest first |
| The activation that called it | `cs activation tree <id>` |

- The list holds finished activations only.
- The gateway does not return the activation ID of an HTTP call. Use the list, or call with `cs invoke`.
- The metric `cs_invocations_total` counts the runs. See [Observability](Operators-Observability#invocations).

[Functions: the activation](Programming-Model-Functions#the-activation-the-durable-record) lists the fields.

## Join a team that already runs Sous

1. **Get an API key.** Ask your tenant's administrator in Tikti for a key for this Sous installation, and for the control plane's URL. The key belongs to one tenant, and its scopes are the actions you may perform. It has an expiry date, and an administrator can revoke it earlier.
2. **Log in.** The CLI asks for the key, or reads it with `--credential-file <file>`:

   ```bash
   cs auth login --api-url https://sous.example.com
   cs auth whoami
   ```

   `cs auth whoami` prints your subject, your tenant and the actions your token grants. You log in once: the CLI renews the token. See [Logging in](Developers-CLI#logging-in).
3. **Pick the namespace** your team uses, or `default` to experiment.
4. **Write and test.** `cs fn init <name>` creates a function, and `cs fn test <name>` runs it on your machine without a server. A function that uses keys or topics needs [`--stack`](Developers-CLI#on-the-services-of-a-stack---stack), with a stack of your own.
5. **Publish and call it** with `cs fn deploy` and `cs invoke`.
6. **Promote it** by moving the team's aliases, usually `staging` first and `prod` after you have checked it.

## Next steps

- [Getting Started](Developers-Getting-Started): do all of this on your machine.
- [CLI](Developers-CLI): the commands, profiles and exit codes.
- [REST API](Developers-REST-API): the requests behind them.
- [Tikti IAM](Enabled-Services-Tikti-IAM): API keys and the list of actions.
