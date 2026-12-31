# Operators: Security

Sous runs code that tenants write, on infrastructure that tenants share. This page tells you what Sous protects, what it does not, and what to check before you open an installation to production traffic.

If you are about to go live, start with the [checklist](#pre-deploy-security-checklist). The sections before it explain each control.

> **Warning:** `cs-python` is not a sandbox by itself. Its audit hook is a best-effort gate that a determined function can defeat. What separates a Python function from the host and from other functions is the Linux namespaces it runs in. Without them (`cs_invoker_pool.isolation.python: none`, or a system other than Linux), run only code you trust.

## Threat model

| Threat | Example | What Sous does |
|---|---|---|
| **Malicious function** | Reads another tenant's data, calls an internal service, steals a key, escapes into the host | A process for each function, the runtime's own limits, capability checks, a concurrency limit per tenant, the private-IP block |
| **Leaked secret** | A function sends a secret out in a response, a log line or an HTTP call | Replaces secret values with `[redacted]` in logs and errors. The manifest and the tenant's egress policy limit which hosts a function reaches |
| **Forged bundle** | An attacker in a tenant's deploy pipeline publishes a changed bundle | Ed25519 signatures made with the tenant's key, checked at publish and before every invocation. Signatures are optional unless you require them |
| **Denial of service** | A tenant or a function fills the gateway, the invoker, codeQ or CefasDB | Rate limits, concurrency limits, limits of memory, processor time and call depth, size limits, bounded retries, dead-letter queues. See [Capacity and Limits](Operators-Capacity-and-Limits) |
| **Side channels** | A tenant learns about another from shared metrics or logs | Metrics and log lines are labelled by tenant, and each activation is stored under its tenant |

What Sous does not protect against:

- **A compromised operator.** Whoever has cluster-admin credentials can read any tenant's secrets, rotate any signing key and bypass every check. Control operators with Kubernetes RBAC and the roles in [Tikti IAM](Enabled-Services-Tikti-IAM).
- **A function that returns its own secrets.** Sous does not search the result of a function. A function can hand a secret to its caller.

## Sandbox model

Two layers hold a function: the process it runs in, and the runtime inside that process. Functions reach the platform only through the host calls of the runtime (`cs.kv`, `cs.http.fetch` and so on), which Sous checks.

### A process for each function

By default (`cs_invoker_pool.isolation.mode: process`) the invoker runs each function in its own process. The process is the `cs-server` program, started again by the invoker. The two talk over pipes.

What this gives you:

- **One function per process.** A process runs one version of one function of one tenant for its whole life. The invoker can keep it for the next invocation of the same version, but never gives it to another function or tenant.
- **Limits.** The process is held to the function's memory and to a limit of processor time. See [Limits of a running function](Operators-Capacity-and-Limits#limits-of-a-running-function).
- **Containment.** When a process passes a limit, crashes or is ended, only its invocation fails.
- **No server credentials.** The process gets only `PATH`, `TMPDIR`, `LANG`, `LC_ALL`, `TZ` and `GORACE` from the invoker's environment, plus `SOUS_FUNCTION_PROCESS=1` and `GOMAXPROCS=2`. `CS_CEFASDB_CREDENTIAL`, `CS_CODEQ_CREDENTIAL` and `VAULT_TOKEN` are not in it. It holds no connection to CefasDB, codeQ or Vault.
- **Platform calls stay with the invoker.** The process receives the bundle, the request, the version's secrets, the tenant's egress policy and the limits. The invoker serves its `cs.kv`, `cs.codeq`, `cs.invoke` and `cs.cadence` calls, always as the tenant of the invocation. `cs.http.fetch` calls leave from the function's process.
- **Clean endings.** The process has its own process group, so the invoker ends it together with whatever it started. When the invoker ends, its function processes end too.
- **The invoker survives memory pressure.** On Linux a function process raises its `oom_score_adj` to 500, so that the kernel ends it before the invoker. If the inherited value is already higher, the process keeps it, and the kernel chooses by memory alone.
- **Closed to other processes of the same user, on Linux.** The server, every function process and every `cs-python` interpreter that runs as the server's user mark themselves as not dumpable (`PR_SET_DUMPABLE`). Only root with `CAP_SYS_PTRACE` can then open their files, environment and memory under `/proc`. The cost: these processes write no core dumps, and a debugger of the same user cannot attach.

What an invocation finds from earlier ones depends on the runtime. In `cs-js` and `cs-wasm`, each invocation gets a fresh interpreter or module instance, so nothing stays in memory. In `cs-python`, a kept process can also keep its interpreter, so module globals, files in the scratch directory and running threads can carry over to the next invocation of the same version. See [Kept interpreters](Creating-Functions-Python#kept-interpreters).

What this does not give you:

- **No operating-system sandbox for the function process.** It has no cgroup, no seccomp filter, no namespaces and no filesystem sandbox. It runs as the server's user, in the same container, with the same network and files. Only the runtime keeps `cs-js` and `cs-wasm` code from the system.
- **No exact memory limit for `cs-js`.** A guard in the process checks every 2 ms. A shorter spike can pass, and the process can stay over the limit for as long as one garbage collection takes.
- **Nothing on Windows.** Process isolation needs a Unix system. On Windows the default mode is `none`.

> **Warning:** With `mode: none`, functions run inside the invoker process. A `cs-js` function then has no memory limit, and a function that fills the memory takes down the invoker and every tenant's work with it. Use it only when you trust all the code.

### The runtimes

| | `cs-js` | `cs-wasm` | `cs-python` |
|---|---|---|---|
| Runs in | Goja, a JavaScript interpreter in Go | wazero, a WebAssembly runtime in Go | A `python3` subprocess |
| Files | None | None, WASI is not registered | On Linux: its scratch directory and what `python3` needs, read-only. Elsewhere: what the server's user can read |
| Starting processes | Not available | Not available | Refused by the audit hook |
| Raw sockets | Not available | Not available | Refused by the audit hook. On Linux its network namespace reaches nothing |
| Native code | Not available | Not available | `ctypes` is refused by the audit hook. On Linux nothing in its scratch directory can be loaded as a library |

**`cs-js`.** Goja has no `require`, `process`, `fs` or native module loader. The language is the boundary: a script cannot get a reference to anything outside the interpreter.

**`cs-wasm`.** wazero refuses every import that the host has not registered. A module cannot use memory outside its linear memory, which cannot grow beyond the version's `memory_mb`. [Host imports](Creating-Functions-WebAssembly#host-imports) lists what a module can call.

**`cs-python`.** Several controls apply to the interpreter:

- **Start.** Sous starts `python3 -I -S`, which ignores `PYTHON*` variables, user site-packages and the usual site setup.
- **Environment.** The interpreter gets `PATH`, a scratch directory and a few fixed settings. Neither the server's environment nor the function's secrets are in it.
- **Bridge.** The interpreter reaches the platform only over two pipes. Every call of the module `cs` is checked outside the interpreter, as a `cs-js` call is. Data on the bridge that breaks its protocol ends the interpreter.
- **Limits.** Before any code of the function runs, the interpreter limits its processor time, the size of the files it writes and, on Linux, its memory. It writes no core files.
- **Audit hook.** The hook refuses to start processes, open sockets, load native code through `ctypes`, lift the limits (`resource.setrlimit`, `resource.prlimit`), send signals (`os.kill`, `os.killpg`, `signal.pthread_kill`) and use shared memory (`mmap`).
- **End.** Sous ends the interpreter at the activation's deadline, and when the caller of a synchronous call goes away. On Linux the system also ends it when its parent process ends. On other systems a thread inside the interpreter does that. A function can defeat that thread, and then runs until its limit of processor time.
- **Reuse.** A kept interpreter serves only the same tenant, namespace, function, version, bundle, secrets, memory limit and `python3`. Its limits apply to each activation.

The shipped server image has no `python3`, so `cs-python` functions do not run in it.

#### Linux namespaces for `cs-python`

On Linux each interpreter runs in its own namespaces by default (`cs_invoker_pool.isolation.python: namespaces`):

| Namespace | What the interpreter sees |
|---|---|
| **User** | It is user 1000, with no capabilities and no way to gain one (`no_new_privs`). Outside, it is the server's user, or `nobody` when the server runs as root. Function code never runs as root |
| **Mount** | Read-only: `/usr`, `/bin`, `/sbin`, the `/lib` directories, the dynamic linker's cache, the time zone, and the Python installation if it is elsewhere. Also `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random`, `/dev/urandom`, and its scratch directory. It does not see the server's configuration and credential files or other activations' scratch directories |
| **PID** | Only its own processes. It cannot list, signal or read those of other functions or of the server. Its `/proc` is its own, or holds only its own memory figures where the container's `/proc` hides files |
| **Network** | A loopback that is down. A socket that gets past the audit hook reaches nothing |
| **IPC and host name** | No System V or POSIX IPC objects of the host. Its host name is `cs-python` |

The scratch directory is at `/work` (the working directory and `TMPDIR`) and at `/tmp`. It is a tmpfs that holds a copy of the bundle's files. Nothing in it can be run as a program or loaded as a library. The kernel holds what the function writes there to `cs_invoker_pool.limits.python_scratch_mb`, 64 MB by default. Its content is never on the host's disk, and disappears with the interpreter.

The interpreter still shares the kernel with the server. It has no seccomp filter and no cgroup of its own.

**What the host must allow.** The server must be able to create user, mount, PID, network, IPC and UTS namespaces and to mount in them:

- Docker's default seccomp profile allows it.
- AppArmor on recent Ubuntu releases, such as 24.04, lets only the programs its profiles name create user namespaces (`kernel.apparmor_restrict_unprivileged_userns`).
- Under AppArmor, as on most Kubernetes nodes, the container runtime's default profile refuses the mounts. The reason reads `making the mounts private: permission denied`. Set the chart's `appArmorProfile.invokerPool`; see [Deployment: Kubernetes](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces).

**When the namespaces are refused.** `cs-python` functions fail with the error type `IsolationUnavailable` (`CS_RUNTIME_EXCEPTION`), and their code does not run. `cs-js` and `cs-wasm` functions are not affected. The invoker tests this once, when it starts, and shows the result in three places:

| Where | Isolated | Refused |
|---|---|---|
| Log at start | An information line | One error that says what was refused and what to change |
| `/readyz` | `cs-python: isolated in Linux namespaces` | A line that begins `cs-python: isolation unavailable`. The invoker stays ready |
| `cs_python_isolation_available` | `1` | `0` |

After you change the policy, restart the invoker.

#### `cs-python` without namespaces

With `cs_invoker_pool.isolation.python: none`, the interpreter runs as the server's user and sees the host as that user does. The server logs a warning at start. The same happens on every system other than Linux, whatever the setting.

> **Warning:** A `cs-python` function then reads every file the server's user can read, including the server's configuration and credential files. Use this only when you trust all the code.

Also expect the following:

- **Other interpreters are visible.** The function sees the other interpreters on the invoker, of any tenant. On Linux it cannot open their files under `/proc`, because each interpreter closes them before its function's code runs.
- **Disk use is not bounded.** The function writes to the host's disk, wherever the server's user can. The scratch quota does not stop an invocation. It only keeps an interpreter that passed the quota from serving the next one.
- **Never run the server as root this way.** Each interpreter would run as root and read every file in its view, including those of the server and of other interpreters. Where root holds `CAP_SYS_PTRACE`, it could read their memory too. The server warns about this in its log and in `/readyz` (`..., and the interpreters run as root`), but starts. The shipped image runs as `nonroot`.

#### Where this was tested

- Process isolation and the `cs-python` bridge: on Linux in a container, and on macOS. The memory limit of `cs-python` applies on Linux only.
- The namespaces: on Linux in Docker containers, as root and as another user, with and without Docker's default seccomp profile, with `/proc` masked and unmasked.
- The Helm chart was not run on a cluster with the namespaces.

## Capability model

A **capability** is something the function's manifest (`manifest.json`) lets it reach. A function reaches nothing that its manifest does not name.

| Host call | Checked against |
|---|---|
| `cs.kv.*` | The operations and key prefixes in the manifest's `kv` section |
| `cs.codeq.publish` | The manifest's `codeq.publishTopics`. Topics that start with `cs.` are always refused |
| `cs.http.fetch` | The tenant's egress policy, the manifest's `http.allowHosts`, then the private-IP block. See [Egress allowlists](#egress-allowlists) |
| `cs.invoke` | The functions in the manifest's `invoke` section |
| Calls to Cadence workflows | The manifest's `cadence.domains`, and the domains that `cs_cadence_poller.tenant_domains` gives the tenant. See [Workflow Clients](Programming-Model-Workflow-Clients) |
| `cs.cadence.heartbeat` | Only a Cadence activity can send one |
| `cs.env.get` | The secrets the version declares. Any other name returns `null` |

The names above are those of `cs-js`. The checks are the same in every runtime.

**Checked twice.** With `mode: process`, the function's process checks each call. For the calls it serves, the invoker checks again, against the manifest of the bundle it resolved, never against what the process says. A process whose checks were bypassed gets no more keys, topics, functions or domains than the manifest grants. `cs.http.fetch` leaves from the function's process and is checked there only.

**When a call is refused.** The call fails with `CS_RUNTIME_CAPABILITY_DENIED` and the reason. The function can catch the error. If it does not, the activation fails, and its record holds the error. Read it with `GET /v1/tenants/{tenant}/activations/{id}`.

**Changing a capability** needs a new version, because a version never changes. The version history therefore shows every change.

## Egress allowlists

A function reaches the network only through `cs.http.fetch` (`cs_http_fetch` and `cs_http_fetch2` in `cs-wasm`), and only the hosts its manifest lists:

```json
{
  "http": {
    "allowHosts": ["api.partner.com", "api.example.com"],
    "timeoutMs": 1000
  }
}
```

`http` is a section of the manifest's `capabilities`. Each entry is an exact host name, compared without regard to case. **Wildcards do not work here:** `*.example.com` in a manifest matches no host.

Sous applies three checks, in this order, and all must pass:

1. The tenant's egress policy, if it has one. A refusal is `CS_EGRESS_DENIED` (HTTP 403).
2. The manifest's `http.allowHosts`. A refusal is `CS_RUNTIME_CAPABILITY_DENIED`.
3. [The private-IP block](#the-private-ip-block). A refusal is `CS_RUNTIME_CAPABILITY_DENIED`.

Only `http` and `https` URLs are accepted. Sous applies the same checks to the target of every redirect, and follows at most five.

### Limit a whole tenant

An **egress policy** applies to all functions of a tenant. It can only narrow what their manifests allow:

```json
{
  "allowed_hosts": ["api.partner.com", "*.example.com"],
  "allowed_cidrs": ["203.0.113.0/24", "2001:db8::/32"],
  "denied_hosts":  ["abuse.example.com"],
  "default_deny":  true
}
```

Save it as `policy.json`, then set it and read it back:

```bash
cs egress set --file policy.json
cs egress get
```

How Sous evaluates a host:

1. `denied_hosts`: a match is refused.
2. `allowed_hosts`: a match is allowed.
3. `allowed_cidrs`: a match is allowed. This applies only when the URL contains an IP address, not to the addresses a host name resolves to.
4. No match: refused with `default_deny: true`, allowed with `default_deny: false`. Use `false` only for tenants you trust.

In `allowed_hosts` and `denied_hosts`, `*.example.com` matches subdomains at any depth (`api.example.com`, `v1.api.example.com`) but not `example.com` itself.

Things to know:

- **A new tenant has no policy.** Its functions reach whatever their manifests list, apart from private addresses. To deny what you did not allow, set a policy with `default_deny: true`.
- **API and permissions.** `GET` and `PUT /v1/tenants/{tenant}/egress-policy` need the actions `cs:egress:policy:read` and `cs:egress:policy:write`. For a tenant without a policy, `GET` returns `{"default_deny": false, "configured": false}`.
- **When a change applies.** At once for new invocations in the process that received it. Other processes apply it within `server.invocation_reads.cache_ttl_ms`, 1 second by default.
- **When the policy cannot be read,** the invocation runs with all egress denied. The next one reads the policy again.

### The private-IP block

No allowlist can open a private address. Sous checks every address that a host name resolves to, and checks again when it connects. A name that changes its address between the two does not get through.

The block covers:

| Range | Addresses |
|---|---|
| Private | `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7` |
| Loopback | `127.0.0.0/8`, `::1/128` |
| Link-local, including cloud metadata endpoints on it | `169.254.0.0/16`, `fe80::/10` |
| Carrier-grade NAT | `100.64.0.0/10` |
| Multicast | `224.0.0.0/4`, `ff00::/8` |
| Unspecified and reserved | `0.0.0.0/8`, `::`, `192.0.0.0/24`, `198.18.0.0/15`, `240.0.0.0/4` |

The list is fixed in the code (`internal/runtime/egress/guard.go`). To block more, use a Kubernetes NetworkPolicy; see [Deployment: Kubernetes](Operators-Deployment-Kubernetes).

To let a function call a private service, deploy an egress proxy with a public IP, allow its host name, and send the function's requests to it.

## Authentication and authorization

Requests carry a bearer token from [Tikti IAM](Enabled-Services-Tikti-IAM). Only health, metrics, the OpenAPI document, `GET /v1/info` and `GET /v1/auth/provider` are public.

- **Tokens.** The control plane and the gateway verify a token with the signing keys that Tikti publishes. They do not ask Tikti about each token, so **a revoked token is accepted until it expires**. Keep token lifetimes short.
- **Actions.** Each control-plane operation needs an action, such as `cs:function:create`, `cs:function:publish`, `cs:schedule:create`, `cs:egress:policy:write` or `cs:audit:read`. The token's roles must grant it.
- **Tenants.** A token of one tenant cannot act on another. The request fails with `CS_AUTHZ_RESOURCE_MISMATCH`. Every record is stored and read under the tenant that was checked.

### Between Sous processes

When the invoker runs in its own process, the other processes send it synchronous calls on `POST /internal/v1/invoke`. They identify themselves with a Tikti access token of the installation's codeQ API key (`plugins.messaging.codeq.credential`).

The invoker accepts a token when Tikti signed it, it has not expired, and it has the tenant and audience of the invoker's own token. It refuses a user's token and a tenant's own codeQ key.

> **Warning:** This endpoint takes the tenant and the principal from the request, because the calling process has already authorized the caller. Whoever holds a token of the installation's codeQ key can run any function of any tenant, here or through the installation's queue. Let only Sous processes reach the endpoint, and give the key to nothing else.

To rotate the key, change the Kubernetes Secret behind `CS_CODEQ_CREDENTIAL`. The Deployments restart to read the new value. See [codeQ credential rotation](Operators-Administrative-Operations#codeq-credential-rotation).

### Shared services

- **CefasDB does not know Sous's tenants.** Sous uses one credential that opens the data of all tenants, and keeps them apart itself. Give the credential only to Sous processes, and let only them reach CefasDB's port.
- **Cadence does not know them either.** It separates domains, not tenants. List each tenant's domains in `cs_cadence_poller.tenant_domains`; a domain belongs to one tenant at most. The control plane refuses a worker binding for any other domain with `403 CS_AUTHZ_DENIED`, without revealing whether another tenant has it. The poller takes no tasks for a stored binding whose tenant does not own its domain. See [Domains](Event-Sources-Cadence-Activities#domains).

## Secrets

A function gets only the secrets that its version declares in `secrets`. The invoker reads their values after it verifies the bundle and before the function's code runs. The function reads them with `cs.env.get`.

| Form | Meaning |
|---|---|
| `"STRIPE_KEY"` | The name is also the path in the provider |
| `"STRIPE_KEY=payments/stripe_key"` | The function sees `STRIPE_KEY`. The provider's path is `payments/stripe_key` |
| `"TIER=payments/multi#json-field:tier"` | The provider returns a JSON document, and the function sees the field `tier` as a string |

Every path is resolved inside the tenant's own subtree. `plugins.secrets.driver` selects the provider: `memory` for development, `vault` for production. See [Vault Secrets](Enabled-Services-Vault-Secrets) and the [Configuration Reference](Operators-Configuration-Reference).

Where secret values go:

- **Not in the bundle.** The version stores only names and paths.
- **Not in CefasDB,** unless a function stores one itself with `cs.kv`.
- **Not in a process environment.** With `mode: process` they cross the pipe to the function's process.
- **Not in `cs.env.list()`,** which returns names only.
- **Redacted in logs and errors.** Sous replaces each value with `[redacted]` in every log line and in the message and stack of the error, before it records or returns them. It also finds a value escaped as a JSON string. Dead-letter envelopes carry the redacted error.

> **Warning:** Redaction has limits. Sous does not look for values shorter than 4 characters. It finds only the exact value, not a part of it or an encoding such as base64. It does not touch the function's result.

When a secret cannot be read, no code of the function runs:

| Error | Cause |
|---|---|
| `404 CS_SECRET_NOT_FOUND` | The provider has no such secret |
| `503 CS_SECRET_UNAVAILABLE` | The provider cannot be reached |

A synchronous caller gets the error and can repeat the call. Queued work goes back to its queue and is delivered again later, without using an attempt of its retry policy.

## Signing and SBOM

A publish can carry an Ed25519 signature. It covers the bundle's digest, the version's configuration, the tenant, namespace and function, and the key's ID.

- **At publish,** the control plane verifies the signature with the tenant's active public key and stores it with the version. By default an unsigned publish is accepted.
- **Before every invocation** of a signed version, the invoker verifies it again with the key that signed it. It trusts a verified signature for `server.invocation_reads.cache_ttl_ms` (1 second by default). A changed bundle, a changed configuration, an unknown key or a revoked key stops the version from running.
- **A version without a signature runs.** The invoker has nothing to verify.

To require signatures, set `plugins.signing.required: true` once every active tenant has a signing key. Unsigned publishes then fail with `CS_SIGNATURE_MISSING`. Unsigned versions published before that keep running.

Every publish also produces a deterministic CycloneDX 1.5 SBOM. It lists the runtime, the bundle's digest and every file in the bundle with its SHA-256. Read it at `GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom`.

[Signing and SBOM](Managing-Functions-Signing-and-SBOM) covers the signed payload, key rotation and the SBOM format.

### Revoking a signing key

Rotating a key does not stop the versions that the old key signed: Sous keeps its public half to verify them. If a private key may have leaked, revoke it, because whoever holds it could have signed other code.

> **Warning:** A revocation is permanent. Every version the key signed stops running until you publish it again with a new key.

1. Create a new key. The file holds the private key, which Sous does not store:

   ```bash
   cs signing-key rotate --out <new-key-file>
   ```

2. Revoke the leaked key. This needs the action `cs:tenant:signing-key:revoke`:

   ```bash
   cs signing-key revoke <kid>
   ```

3. Publish again, signed with the new key, each version that must keep running. Use `cs publish --sign-key <new-key-file>`.
4. Point the aliases at the new versions.

The API call for step 2 is `POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke`. After it:

- Every version the key signed fails with `CS_SIGNATURE_INVALID`. A synchronous caller gets `400 CS_SIGNATURE_INVALID`, and queued work fails with it.
- A publish signed with the key fails with `400 CS_SIGNATURE_INVALID`.
- If you revoke the active key, it stays active but signs nothing until you rotate.
- The process that received the call applies it at once. Every other process applies it within `server.invocation_reads.cache_ttl_ms`, 1 second by default.
- Revoking a key again keeps the time of its first revocation. Only the first is audited, as `tenant.signing_key.revoke`. A rotation at the same time does not undo it.

## Audit

The control plane writes an audit event after it stores each change:

| Resource | Changes recorded |
|---|---|
| Function | Create, delete, draft upload, publish |
| Alias | Set, delete |
| Schedule | Create, update, delete |
| Subscription | Create, update, enable, disable, delete |
| Cadence worker binding | Create, update, delete |
| Signing key | Rotate, revoke |
| Egress policy | Write |

**Where events go.** `plugins.audit.sink` selects `stdout`, `codeq` or `webhook` (HMAC-signed). If the sink fails, the change stands and the server logs a warning, so the event can be missing from the sink.

**Reading them.** CefasDB also keeps each tenant's events for `cs_control.limits.activation_ttl_seconds`. List them, newest first:

```bash
cs audit list --since 24h --action function.publish
```

The API is `GET /v1/tenants/{tenant}/audit?since=&actor=&action=&limit=&cursor=`. It needs the action `cs:audit:read`, and a token of another tenant is refused.

**Keeping them longer.** Consume the codeQ topic, or send the webhook to your SIEM. See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) for the event schema and long retention.

## Pre-deploy security checklist

Check every item before you open an installation to production traffic. If one fails, do not launch.

### 1. Isolation

- [ ] `cs_invoker_pool.isolation.mode` is `process` (the default) on every process with the `invoker` role, unless you trust all the code.
- [ ] `workers.max_inflight`, `isolation.spare` and `isolation.keep` fit the memory of the invoker's machine or container. See [Sizing](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function).
- [ ] `SOUS_FUNCTION_PROCESS` and `SOUS_PYTHON_SANDBOX` are not set in the environment of any Deployment.

If you run `cs-python` functions:

- [ ] `cs_invoker_pool.isolation.python` is `namespaces` (the default) on every Linux invoker, and the start log has no warning about it.
- [ ] The kernel and the container's seccomp and AppArmor profiles allow the namespaces and the mounts: `/readyz` says `cs-python: isolated in Linux namespaces`, and `cs_python_isolation_available` is 1.
- [ ] No invoker runs as root with `cs_invoker_pool.isolation.python: none`.

### 2. Capability enforcement

Sous enforces these itself. Confirm them with a test function:

- [ ] `cs.kv.*` refuses a key prefix or an operation that the manifest does not list.
- [ ] `cs.codeq.publish` refuses a topic that the manifest does not list, and every topic that starts with `cs.`.
- [ ] `cs.http.fetch` refuses a host that the manifest does not list, a host that the tenant's egress policy denies, and a private address.
- [ ] `cs.env.get` returns `null` for a name that the version does not declare.
- [ ] Each tenant that needs a tenant-wide limit has an egress policy with `default_deny: true`.

### 3. Network controls

- [ ] The HTTP gateway (port 8081) is the only public ingress.
- [ ] The control plane (port 8080) is reachable only from the networks of tenants' tools (CLI, CI/CD).
- [ ] The invoker's listener (port 8082, with `POST /internal/v1/invoke`) is reachable only from the other Sous processes and from monitoring.
- [ ] CefasDB is reachable only from the Sous processes.
- [ ] Invokers reach CefasDB, codeQ, Tikti and Vault, plus the hosts that functions may call. A NetworkPolicy denies every other egress.
- [ ] Pollers reach only Cadence, CefasDB, codeQ, Tikti and the invoker.
- [ ] Vault is reachable only from the processes with the `invoker` role.
- [ ] `/metrics` has a port of its own (`server.metrics.addr`), which only the monitoring namespace reaches.

### 4. Token and role controls

- [ ] Every external request, except to the public endpoints, needs a Tikti token.
- [ ] Access tokens from Tikti have a short lifetime, because Sous accepts a revoked one until it expires.
- [ ] Every Sous process of the installation reads the same codeQ API key.
- [ ] The codeQ tenant reserved for the installation has no other members. Whoever can write to `cs.invoke` can run any function of any tenant.
- [ ] The installation's codeQ key has the scope `codeq:schedules:manage`, which schedules need, and not `codeq:admin`, which opens every administrative route of its tenant on codeQ.
- [ ] Tenants' own codeQ keys have neither of those two scopes.
- [ ] Every codeQ key has the four worker scopes (`codeq:claim`, `codeq:heartbeat`, `codeq:nack`, `codeq:result`), and no scope beyond those named here. With the worker scopes, its token may work on any task of its tenant that codeQ does not reserve.
- [ ] `CS_CEFASDB_CREDENTIAL` and `CS_CODEQ_CREDENTIAL` come from Kubernetes Secrets, and you rotate them before they expire.
- [ ] CefasDB runs with `-identity-jwks-url`. Without it, CefasDB accepts every caller.
- [ ] `plugins.persistence.cefasdb.tls.enabled` is `true`.
- [ ] Each tenant's codeQ credential is stored only in that tenant's secret `codeq/credential`.
- [ ] The Vault token comes from the `VAULT_TOKEN` environment variable, not from the YAML.
- [ ] With Cadence, `cs_cadence_poller.tenant_domains` gives each tenant that binds workers its own domains, and `cs_cadence_bindings_unowned` is `0` on every poller.

### 5. Data controls

- [ ] CefasDB runs with `-fsync` and with its TTL reaper on, and its data directory is backed up.
- [ ] Functions do not return secrets in their results, which Sous does not redact.
- [ ] `cs_invoker_pool.limits.max_result_bytes` and `cs_invoker_pool.limits.max_log_bytes` have the values you want. A cut log ends with `CS_LOG_LIMIT_EXCEEDED`.
- [ ] Activation records carry the field `sampling_decision`, which shows why a record was kept or reduced.

### 6. DoS protection

- [ ] The gateway's `limits.max_body_bytes`, `limits.max_header_bytes` and `limits.max_query_bytes` are set.
- [ ] The rate limit per tenant (`rate_limits.tenant_rps`) fits your tenants.
- [ ] `workers.max_inflight` is larger than the limit per tenant (64, or `CS_INVOKER_TENANT_INFLIGHT`), so that one tenant cannot fill an invoker.
- [ ] Each version's `memory_mb` fits its function.
- [ ] The Cadence poller's `limits.max_inflight_tasks_default` is set.
- [ ] Retries are bounded: `retry.max_attempts` (at most 10) and `retry.max_ms`.
- [ ] Something consumes the dead-letter topics.

### 7. Supply-chain controls

- [ ] `plugins.signing.required` is `true` in production, once tenants have signing keys.
- [ ] `cs:tenant:signing-key:rotate` and `cs:tenant:signing-key:revoke` are granted only to the tenant's administrators.
- [ ] Every signing key that may have leaked is revoked, and the versions it signed are published again with a new key.
- [ ] The Helm values pin container images by digest.
- [ ] `cs_control.publish.imports.allowed_mirrors` is empty (no remote fetching), or lists only mirrors that you own.

Sous always does the following, with no setting: it computes the SHA-256 of every published bundle, verifies it when the invoker reads the bundle from storage, and stores an SBOM for every version.

### 8. Observability and audit controls

- [ ] You collect the metrics of errors, refusals, queue lag, running invocations, retries and dead letters.
- [ ] Logs include `request_id` and `activation_id`.
- [ ] The `traceparent` of an HTTP request is recorded in its activation's trigger.
- [ ] `server.tracing.tenant_topics` is off (the default), unless consumers of the tenants' topics may see the trace IDs of the invocations that publish to them.
- [ ] Audit events go to a sink with long retention (a SIEM webhook, or the `codeq` topic with a consumer that stores them), not only to stdout.
- [ ] Audit events carry the actor's `sub`, the action, the resource and the outcome.
- [ ] Prometheus loads the burn-rate alerts of `deploy/observability/alerts.rules.yaml`.
- [ ] Each alert's `runbook_url` points at a runbook that you own.

## Next steps

- [Runbooks](Operators-Runbooks): what to do when a signing key leaks or the audit sink drops events.
- [Observability](Operators-Observability): the signals behind `CS_RUNTIME_CAPABILITY_DENIED`, `CS_EGRESS_DENIED` and `CS_AUTHZ_RESOURCE_MISMATCH`.
- [Configuration Reference](Operators-Configuration-Reference): every setting this page names.
- [Tikti IAM](Enabled-Services-Tikti-IAM): actions, roles and keys.
