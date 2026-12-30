# Operators: Security

Sous executes untrusted code authored by tenants on shared infrastructure. The security model treats the platform as a multi-tenant compute layer that must enforce isolation across every dimension a tenant might exploit: process boundaries, network reachability, persistent storage, credential material, and the supply chain that produces the bundle in the first place. This page walks through the threat model, the defences the platform composes to mitigate each branch, and the pre-deployment checklist that operators run before opening a cluster to production traffic.

The defences fall into four categories that map cleanly onto the codebase. Process isolation lives in `internal/worker/` (a process for each function) and `internal/runtime/` (the Goja interpreter for `cs-js`, wazero for `cs-wasm`, and the Python subprocess for `cs-python`). Network isolation lives in `internal/runtime/egress/` and the per-runtime host shims. Identity and access control delegate to [Tikti IAM](Enabled-Services-Tikti-IAM). Supply-chain integrity composes SHA-256 verification, Ed25519 signing, and CycloneDX SBOMs — all detailed in [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

## Threat model

Sous is designed against the following adversaries, ordered by how often they appear in real incidents.

**Malicious tenant code.** A tenant publishes a function that attempts to read another tenant's stored data, dial an internal-only service, exfiltrate the platform's signing key, or escape the sandbox into the host process. Mitigation: a process for each function, the runtime sandbox, capability allowlists, the per-tenant inflight semaphore, and the private-IP block.

**Credential exfiltration.** A function captures the secret material the invoker injects, then leaks it through a response body, a log line, an outbound HTTP call, or a side-channel encoded into a deliberate timing pattern. Mitigation: the invoker replaces the values of a version's secrets by `[redacted]` in the activation's log and in its error; the egress allowlists limit where leaked material can travel: a function reaches only the hosts its manifest lists, and a tenant's egress policy, when the tenant has one, narrows that further. The result a function returns is not searched: a function can hand a secret to its caller.

**Supply-chain forgery.** An attacker who compromised a tenant's deploy pipeline pushes a tampered bundle. The bundle SHA matches what the publisher uploaded, but the bundle did not originate from the tenant. Mitigation: Ed25519 publish-time signatures pinned to the tenant's active public key, plus invoke-time re-verification.

**Denial of service.** A tenant — or a single misbehaving function — saturates the gateway, the invoker pool, codeQ, or CefasDB. Mitigation: per-tenant rate limits at the gateway, per-tenant inflight semaphore at the invoker, the memory, processor-time and call-depth limits of a function, body/header/query caps, max-log-bytes truncation, retry budgets, and DLQ overflow.

**Side channels.** A tenant attempts to infer another tenant's behaviour by observing shared metric labels, shared log streams, or shared timing on common infrastructure. Mitigation: per-tenant labelling on every metric and log line; activation records always stored under their tenant.

The threat model explicitly does not cover defence against a compromised operator. An operator who holds cluster-admin credentials can read any tenant's secrets, rotate any signing key, and bypass every runtime check. Operator access control happens through Kubernetes RBAC and the Tikti role assignments documented in [Tikti IAM](Enabled-Services-Tikti-IAM).

## Sandbox model

User code is held by two layers: the process it runs in, and the runtime inside that process. The runtimes share a uniform set of host functions exposed through the `cs.*` global object.

### A process for each function

With `cs_invoker_pool.isolation.mode: process`, which is the default, the invoker runs every function in a process of its own (`internal/worker/`). The process is the server's own program, started again by the invoker; there is no second binary. It talks to the invoker over two pipes.

What this gives:

- **One function, one tenant.** A process runs one version of one function of one tenant and nothing else for as long as it lives. A process that answered may be kept for the next invocation of the same version of the same function; it is never given to another function, and so never to another tenant. Each invocation still gets a fresh interpreter, so nothing one invocation left in memory is visible to the next.
- **Limits.** The process is held to the function's memory (`memory_mb`) and to a limit of processor time. [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) says how, for each runtime.
- **Containment.** When the process passes a limit, crashes, or is ended, its invocation fails and nothing else does. The invoker and the functions of other tenants go on.
- **A small environment.** The process gets none of the invoker's environment except `PATH`, `TMPDIR`, `LANG`, `LC_ALL`, `TZ` and `GORACE`, plus `SOUS_FUNCTION_PROCESS=1` and `GOMAXPROCS=2`. The credentials that reach the server through its environment (`CS_CEFASDB_CREDENTIAL`, `CS_CODEQ_CREDENTIAL`, `CS_CODEQ_WORKER_ACCOUNT`, `CS_TIKTI_API_KEY`, `VAULT_TOKEN`) are not in it. The process holds no connection to CefasDB, codeQ or Vault.
- **Platform calls stay with the invoker.** The process is handed the bundle, the request, the secrets of the version, the tenant's egress policy and the limits. `cs.kv` and `cs.codeq` calls go back to the invoker, which serves them as the tenant of the invocation, whatever the process says. `cs.http.fetch` calls leave from the function's process, under the same checks as before.
- **Clean endings.** The process runs in a process group of its own, so that it and whatever it started are ended together. When the invoker ends, its function processes end too. On Linux the process raises its `oom_score_adj` to 500, so that a kernel that runs out of memory chooses it before the invoker; where the value it inherited is already higher, it keeps that, and the kernel chooses by memory alone.
- **Closed to other processes of the same user, on Linux.** The server, every function process and every cs-python interpreter that runs as the server's user mark themselves as not dumpable (`PR_SET_DUMPABLE`), so their entries under `/proc` (open files, environment, memory) are open only to root with `CAP_SYS_PTRACE`. A cs-python interpreter that runs as the server's user (`cs_invoker_pool.isolation.python: none`, or a system other than Linux), which can open files under `/proc`, cannot read the server's credentials from its environment, nor open the pipes between the invoker and the processes of other functions, nor the bridge of another interpreter, to read or forge what passes there. An interpreter does it itself, through `_ctypes`, after its limits and before any code of its function runs, since the kernel makes a process dumpable again when it starts a program; one that cannot stops there. In exchange these processes write no core dumps, and a debugger running as the same user cannot attach to them.

What this does not give:

- **No cgroups, no seccomp filter, no namespaces, no filesystem sandbox for the function process.** A function process runs as the same user as the server, in the same container, with the same network and the same view of the filesystem. Nothing but the runtime inside it keeps cs-js and cs-wasm code from the system. A cs-python interpreter is a process apart, and on Linux has namespaces of its own (see [The runtimes](#the-runtimes)).
- **No exact memory limit for cs-js.** The limit is kept by a guard inside the process that looks every 2 ms; a spike shorter than that can pass, and the process can be over the limit for as long as one collection of its garbage takes.
- **Nothing on Windows.** Process isolation needs a Unix system. On Windows the default mode is `none`.

With `mode: none` functions run inside the invoker process, as they did before process isolation: a cs-js function has no memory limit, and a function that fills the memory of the process takes the invoker and the work of every tenant with it. Use it only for installations that run only code they trust.

Process isolation and the memory limit of cs-python were tested on Linux in a container and on macOS, and so was its bridge, through the namespaces on Linux. The namespaces of cs-python were tested on Linux in Docker containers, as root and as another user, under Docker's default seccomp profile and without one, and with the container's `/proc` both masked, as Docker masks it by default, and unmasked. The Helm chart was not run on a cluster with them.

### The runtimes

`cs-js` runs JavaScript inside a Goja interpreter. Goja is a pure-Go ECMAScript implementation with no FFI surface: there is no `require`, no `process`, no `fs`, no native module loader, and no way for user code to obtain a reference to a host pointer. The boundary between user code and the process around it is enforced at the language level by Goja: a hostile script cannot construct a runtime value that escalates outside the interpreter. With `mode: process` that process is the function's own; with `mode: none` it is the invoker, and the OS enforces no memory boundary between the function and the invoker.

`cs-wasm` runs WebAssembly modules inside the wazero runtime. wazero is a pure-Go WebAssembly runtime that enforces linear-memory bounds and refuses every import the host has not explicitly registered. The runtime exports host functions for key-value access, codeQ publishing, outbound HTTP, logging and the secrets of the version (`cs_kv_*`, `cs_codeq_publish`, `cs_http_fetch2`, `cs_log_write`, `cs_env_get`, `cs_env_list`; see [Creating Functions: WebAssembly](Creating-Functions-WebAssembly#host-imports)), under the same checks as their `cs-js` counterparts; WASI is not registered. User code cannot allocate memory outside the module's linear-memory region, and that region cannot grow beyond the version's `memory_mb`.

`cs-python` runs Python source in a `python3` subprocess, started by the function's process or, with `mode: none`, by the invoker. The subprocess launches `python3` with the `-I` (isolated) and `-S` (no site init) flags, which disable user site-packages, ignore the `PYTHON*` environment variables, and skip the usual import-site bootstrap. The child inherits a minimal environment (`PATH` and a scratch directory): neither the operator's environment nor the resolved secrets reach it there. It reaches the platform only through its bridge, two pipes the runner serves: every call of the module `cs` — keys, codeQ, HTTP, the secrets of the version through `cs.env`, heartbeats — goes to the same host as a cs-js call and is checked the same way, on the Go side, where nothing in the interpreter reaches. What the function sends on the bridge that is not a frame of its protocol ends the interpreter. Before any code of the function runs, the interpreter takes on a limit of processor time, a limit on the size of the files it writes, writes no core files and, on Linux, a limit of memory; the audit hook refuses `resource.setrlimit` and `resource.prlimit`, so the function cannot lift them. The hook also refuses signals (`os.kill`, `os.killpg`, `signal.pthread_kill`), so a function cannot end the server or other functions, and shared memory (`mmap`), which the memory limit would not count. The interpreter ends when the process that started it ends, even if it left that process's group: on Linux the system ends it, and on other systems, where the interpreter is not isolated, a thread the interpreter starts before any code of the function does. That thread is a gate inside the interpreter, as the audit hook is: a function that sets out to defeat it, or that is held in one call of native code, runs on as far as its limit of processor time lets it (see [Process isolation](Creating-Functions-Python#process-isolation)). The runner kills the child when the activation's deadline passes, and also when the caller of a synchronous invocation goes away. A function process keeps the interpreter of an activation that answered for the next activation of the same version, which finds the module as the last one left it: the interpreter is keyed by the tenant, the namespace, the function, the version and the digest of the bundle, as the function process is, and by the secrets of the version, its memory limit and its `python3`, so it never serves another tenant, another function, another version or other secrets, and its limits hold for each activation (see [Kept interpreters](Creating-Functions-Python#kept-interpreters)).

On Linux each interpreter runs in namespaces of its own, which is the default (`cs_invoker_pool.isolation.python: namespaces`):

- **Its own user.** In its user namespace the interpreter is user 1000, holds no capability and cannot gain one (`no_new_privs`). Outside, it is the server's user, or `nobody` when the server runs as root, so that no code of a function ever runs as root.
- **Its own files.** Its mount namespace has a root of its own that holds, read-only, only what `python3` needs to start: `/usr`, `/bin`, `/sbin`, the `/lib` directories, the cache of the dynamic linker, the time zone and, for an interpreter installed outside them, its installation. Besides those it has `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random` and `/dev/urandom`, and its scratch directory, at `/work` (its working directory and `TMPDIR`) and at `/tmp`: a tmpfs of its own, with a copy of the files of its bundle, where nothing can be run as a program or loaded as a library. What the function writes there is held to `cs_invoker_pool.limits.python_scratch_mb`, 64 MB by default, by the kernel, is never on the disk of the host, and goes with the interpreter. The server's configuration and credential files, the scratch directories of other activations and the rest of the host are not in its view.
- **Its own processes.** In its PID namespace the interpreter is the first process and sees no other. Its `/proc` is that of its namespace; where the container's `/proc` hides some of its files, as container runtimes do by default, the kernel refuses a new one, and the interpreter gets a `/proc` that holds only its own memory figures. Either way it cannot list, signal or read the processes of other functions or of the server: not their input, their working directory or their environment.
- **No network.** Its network namespace has nothing but a loopback of its own, which is down. A socket the interpreter opens, should one get past the audit hook, reaches nothing.
- **Its own IPC and host name.** It shares no System V or POSIX IPC object with the host, and its host name is `cs-python`.

The server's own program builds this view: the runner starts it again in the new namespaces, it mounts the interpreter's root, and then it becomes the interpreter, which keeps the limits, the audit hook, the deadline and the parent-death signal described above. This needs a kernel and a container policy that let an unprivileged process create user, mount, PID, network, IPC and UTS namespaces and mount in them. Docker's default seccomp profile does. AppArmor on recent Ubuntu releases, 24.04 among them, lets only the programs its profiles name create user namespaces (`kernel.apparmor_restrict_unprivileged_userns`), and other seccomp or AppArmor profiles may refuse the namespaces or the mounts. Where they are refused, a cs-python function fails with error type `IsolationUnavailable` (`CS_RUNTIME_EXCEPTION`), which says what was refused, and its code does not run.

The invoker tries this once as it starts, on Linux, with the isolation on: it starts an interpreter that runs nothing in its namespaces. When that fails it logs one error that says what was refused and what to change, `/readyz` adds a line that begins `cs-python: isolation unavailable`, and the gauge `cs_python_isolation_available` reads 0. The invoker stays ready, since its cs-js and cs-wasm functions run, and its cs-python functions fail as above until the policy changes and the invoker starts again. Under AppArmor, as on most Kubernetes nodes, the container runtime's default profile refuses the mounts, and the reason reads `making the mounts private: permission denied`; [Deployment (Kubernetes)](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces) says what a pod needs, and the chart's `appArmorProfile.invokerPool` gives it.

With `cs_invoker_pool.isolation.python: none` the interpreter runs as the server's user, with the server's view of the host, and the server logs a warning at start. A cs-python function then reads every file that user can read, the server's configuration and credential files among them, and sees the other cs-python interpreters on the same invoker, whatever their tenant, though not their files under `/proc`, their bridges among them, which each interpreter closes to the other processes of its user before any code of its function runs: use it only for installations that run only code they trust. Such a function also writes to the disk of the host, in its scratch directory or wherever that user may write, and nothing holds an invocation to the quota of the scratch directory while it runs: the quota then only keeps an interpreter that passed it from serving the next invocation (see [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function)). A server that runs as root takes this away: each interpreter then runs as root, reads every file in its view whatever its mode, those of the other interpreters and of the server among them, and, where root holds `CAP_SYS_PTRACE` (as it does outside a container; container runtimes drop it by default), their memory too, since being not dumpable does not keep root out. The server says so at start, in a warning and in the invoker's `/readyz` (`..., and the interpreters run as root`), and starts all the same, since the operator chose `none`; run it as another user, as the shipped image does (`nonroot`), or keep the namespaces, where an interpreter runs as `nobody`. Systems other than Linux have no such namespaces, and there every interpreter runs as the server's user whatever the setting; that is how cs-python runs on macOS for development.

The namespaces are what separates an interpreter from the host and from other functions; the audit hook, which denies process spawning, raw sockets and native loading, stays a best-effort gate inside the interpreter. The interpreter has no seccomp filter and no cgroup of its own: it shares the kernel with the server, and its memory and processor time are bounded by the limits above, and what it writes by the quota of its scratch directory, which is memory of the server's container. The server image has no `python3`, so cs-python functions do not run in it as shipped.

`cs-js` and `cs-wasm` block the same host primitives:

- No filesystem access. The runtimes have no file operations.
- No process spawning. The runtimes have no `fork`, `exec`, `os/exec` equivalents.
- No raw network sockets. User code cannot open TCP, UDP, or Unix sockets directly; it dials through `cs.http.fetch`, which routes through the egress matcher.
- No native module loading. User code cannot load shared libraries or invoke FFI.

`cs-python` refuses process spawning, raw sockets and native loading through its audit hook; on Linux its namespaces keep it from the files, the processes and the network of the host, as described above. Its way to the outside is the module `cs`, whose calls the runner makes for it.

In every runtime, user code accesses external state exclusively through the `cs.*` host functions: `cs.env.get` (`cs_env_get` in cs-wasm), `cs.http.fetch`, `cs.kv.*`, `cs.codeq.publish`, `cs.invoke`, `cs.cadence.*`, as `cs_*` imports in cs-wasm and over the bridge in cs-python. Every host function runs under the activation's tenant identity and applies the capability checks described below before performing the underlying operation. With `mode: process` the checks run in the function's process, and the invoker carries out the `cs.kv`, `cs.codeq`, `cs.invoke` and `cs.cadence` calls for the tenant of the invocation. Before it does, the invoker checks each call again, with the same checks, against the capabilities of the manifest of the bundle it resolved for the invocation, never against anything the process says (`internal/worker/check_unix.go`): the op and the prefix of a key, the topic of a message, the function a call names, the Cadence domain of a call to a workflow, and that only a Cadence activity sends heartbeats. A call to a workflow is also held to the domains `cs_cadence_poller.tenant_domains` gives the tenant, which the control plane checks at publish too ([Workflow Clients](Programming-Model-Workflow-Clients)): Cadence keeps domains apart, not tenants. A process whose checks were got around gets no more than the manifest grants, and a refused call answers the same `CS_RUNTIME_CAPABILITY_DENIED` as the check in the process.

## Egress allowlists

The runtime denies outbound network egress by default. A function reaches the network only through the fetch of its runtime — `cs.http.fetch` in cs-js and cs-python, `cs_http_fetch` in cs-wasm — which the platform makes for it, through the same checks in every runtime: the manifest's allowlist, the tenant's policy and the private-IP block below. A cs-python interpreter has no other way out: its audit hook refuses the sockets it would open itself, and on Linux its network namespace has nothing to reach. A function that needs to reach the public internet declares the allowed hosts in its manifest:

```json
{
  "http": {
    "allowHosts": ["api.partner.com", "*.example.com"]
  }
}
```

`cs.http.fetch` consults the manifest list on every call. A wildcard entry (`*.example.com`) matches any direct subdomain (`api.example.com`, `v1.api.example.com`) but never the apex (`example.com`).

The manifest list is the per-version contract. Operators run a per-tenant policy on top of it through the **EgressPolicy** record introduced by E6.02. The policy is stored in CefasDB and is compiled into the matcher defined in `internal/runtime/egress/policy.go`:

```json
{
  "allowed_hosts": ["api.partner.com", "*.example.com"],
  "allowed_cidrs": ["203.0.113.0/24", "2001:db8::/32"],
  "denied_hosts":  ["abuse.example.com"],
  "default_deny":  true
}
```

The matcher evaluates `denied_hosts` first, then `allowed_hosts` (case-insensitive), then `allowed_cidrs` (when the host parses as a literal IP). With `default_deny: true` the matcher rejects any destination that does not match, returning `CS_EGRESS_DENIED` (HTTP 403) with a reason naming the rule that fired. With `default_deny: false` the matcher permits everything not on the deny list, suitable only for trusted internal tenants.

A tenant without a policy has no tenant-level limit: its functions reach the hosts their manifests list, and the private-IP block below still applies. A new tenant therefore starts without one; to deny what the tenant did not allow, put a policy with `default_deny: true`.

The control plane CRUD endpoints (`GET /v1/tenants/{tenant}/egress-policy`, `PUT .../egress-policy`) gate reads and writes through the Tikti actions `cs:egress:policy:read` and `cs:egress:policy:write`. The GET answers the policy that applies, with `configured` saying whether the tenant has one of its own; for a tenant without one, that is `{"default_deny": false, "configured": false}`.

The invoker reads the policy of a tenant once, compiles it, and keeps it for `server.invocation_reads.cache_ttl_ms` (1 s by default). A policy put through a `cs-server` process applies to the invocations that process starts from then on; the other processes apply it within that time. A policy that cannot be read is not kept: the invocation denies all egress, and the next one reads the policy again.

### The private-IP block

The runtime applies a non-negotiable private-IP block after the allowlist resolves. The block matches the CIDR list pinned in `isPrivateIP` (`internal/runtime/runner.go`):

```
10.0.0.0/8
172.16.0.0/12
192.168.0.0/16
127.0.0.0/8
::1/128
fc00::/7
```

The list covers RFC 1918 private space, loopback, IPv6 unique-local addresses, and IPv6 loopback. The list is intentionally narrow and exhaustive: every entry is a hard-coded CIDR in `isPrivateIP`, evaluated against the resolved destination IP after DNS. Operators that need broader cuts (link-local `169.254.0.0/16` / `fe80::/10`, multicast `224.0.0.0/4`, instance-metadata endpoints) layer them through the cluster NetworkPolicy and the deployment guidance in [Deployment Kubernetes](Operators-Deployment-Kubernetes).

An EgressPolicy entry that resolves to a private range is still rejected. The allowlist cannot override the private-IP invariant — an operator who needs to dial a private service from inside a function deploys an explicit egress proxy (under an allowed hostname on a public IP) and routes the function through it.

## Capability model

User code reaches the platform through `cs.*` host functions. Each host function consults a capability allowlist before it performs the underlying operation:

- `cs.kv.get`, `cs.kv.set`, `cs.kv.del` validate the operation against the function manifest's `kv` allowlist (key prefixes plus permitted ops).
- `cs.codeq.publish` validates the topic against the manifest `codeq.publishTopics` allowlist.
- `cs.http.fetch` validates the hostname against the manifest `http.allowHosts` list, then through the EgressPolicy matcher, then through the private-IP block.
- `cs.env.get` resolves only the secret names the function declared in `VersionConfig.Secrets`. Names not in the declaration return `null`.

A capability violation fails the activation with `CS_RUNTIME_CAPABILITY_DENIED` and a reason naming the rule that fired. The invoker stamps the violation onto the activation record so operators can audit it through the standard `GET /v1/tenants/{tenant}/activations/{id}` endpoint.

The capability declarations are immutable per version: changing the allowlist requires publishing a new version, which is signed and recorded under a new monotonic version number. This makes capability changes auditable through the version history rather than mutable through a separate API.

## Authentication and authorization

Every external request to a Sous cluster but the public ones (health, metrics, the OpenAPI document, `GET /v1/info` and `GET /v1/auth/provider`) carries a bearer token issued by [Tikti IAM](Enabled-Services-Tikti-IAM). The control plane and the HTTP gateway verify the token with the signing keys Tikti publishes and reject requests with invalid or expired tokens. They do not ask Tikti about each token, so a revoked one is accepted until it expires.

The token resolves to a `sub` (the subject identifier) and a list of roles. The control plane enforces Tikti actions on every mutation; the action name follows the colon-separated convention (`cs:function:create`, `cs:function:publish`, `cs:schedule:create`, `cs:egress:policy:write`, `cs:audit:read`). There is no central action map: each handler names its action when it calls `authorize` (`internal/roles/control/main.go`), and `authz.CheckAction` (`internal/authz/authz.go`) checks it against the principal's roles. A new endpoint names its action the same way.

When the invoker runs in a process of its own, the other processes of the installation send it the invocations whose callers wait, on `POST /internal/v1/invoke` of the invoker's listener. The processes recognize each other by a Tikti access token of the installation's own codeQ API key (`plugins.messaging.codeq.credential`): the invoker accepts a bearer token when the configured Tikti signed it, it has not expired, and it carries the same tenant and the same audience as the invoker's own token (`internal/invoke/installation.go`). A user's token for Sous, or a tenant's own codeQ key, is refused. No separate secret or setting exists for this, and the trust is not wider than before: whoever holds a token of that key can already put invocations for any tenant on the installation's queue. The endpoint takes the tenant and the principal of an invocation from the request it is sent, because the calling role has already authenticated and authorized the caller; this is why nothing but the installation's own processes may reach it. Operators rotate the key through the Kubernetes Secret behind `CS_CODEQ_CREDENTIAL`; the Deployments restart to pick up the new value.

Cross-tenant access is denied at the authorize() layer with `CS_AUTHZ_RESOURCE_MISMATCH`. The handlers never reach another tenant's records because every record is stored and read under the tenant of the checked request.

Sous reaches CefasDB with one credential, which opens the data of all tenants. CefasDB does not know Sous's tenants; their separation is enforced by Sous. Give the credential to nothing but the Sous processes, and let only them reach CefasDB's port.

Cadence does not know Sous's tenants either: a domain is what it keeps apart. Sous gives each tenant the domains that the operator lists in `cs_cadence_poller.tenant_domains`, each domain to one tenant at most. A worker binding names only a domain of its tenant: the control plane refuses another with `403 CS_AUTHZ_DENIED`, the same answer whether another tenant has the domain or none does, and the poller takes no task of a stored binding whose tenant does not own its domain. See [Domains](Event-Sources-Cadence-Activities#domains).

## Secrets

Sous does not inject secrets by default. A function declares the secrets it needs in `VersionConfig.Secrets` and the invoker resolves them at activation start, after bundle SHA verification and before user code runs. Three reference forms are accepted:

- `"STRIPE_KEY"` — the lookup path matches the environment-variable name.
- `"STRIPE_KEY=payments/stripe_key"` — `STRIPE_KEY` is the env var the function sees through `cs.env.get("STRIPE_KEY")`; `payments/stripe_key` is the provider-specific lookup path.
- `"TIER=payments/multi#json-field:tier"` — the provider returns a JSON document and the invoker exposes the named field as a string.

The shipped providers are `memory` (development) and `vault` (production). The provider is selected through `plugins.secrets.driver`; the configuration knobs are documented in [Operators Configuration Reference](Operators-Configuration-Reference) and the production vault topology lives in [Vault Secrets](Enabled-Services-Vault-Secrets).

The injection contract guarantees:

- Secret material never lands in the bundle. The publisher only stores names.
- Sous does not store secret material in CefasDB. The invoker resolves it through the provider and hands the values to the runtime (`runtime.WithEnv`); with `mode: process` they cross the pipe to the function's process and are in no process environment. A function that stores a secret with `cs.kv` does put it there.
- The runtime itself never appends secret material to activation logs. When a function logs a secret, or fails with one in its error, the invoker replaces the value by `[redacted]` before the activation is recorded or answered (`redactSecrets` in `internal/roles/invoker/executor.go`): in every log line, and in the message and the stack of the error, also where the value appears escaped as a JSON string. A dead-letter envelope carries the error after this replacement.
- The replacement has limits. Values shorter than 4 characters are not looked for. Only the exact value is found, not an encoding of it such as base64 or a part of it. The result a function returns is its answer to its caller and is not touched.
- `cs.env.list()` returns the declared names only; values do not appear in the output.

A missing secret fails the activation with `CS_SECRET_NOT_FOUND` (HTTP 404) before any code executes; an unreachable provider fails with `CS_SECRET_UNAVAILABLE` (HTTP 503). A caller that waits gets that error and may repeat the call; queued work goes back to the queue and is delivered again later, without using up an attempt of its retry policy.

## Signing and SBOM

Every publish carries an Ed25519 signature over a canonical payload that binds the bundle digest and the configuration of the version to the (tenant, namespace, function) tuple and the id of the key. The publish handler verifies the signature against the tenant's active public key and persists the signature on the `VersionRecord`. The invoker re-verifies before every invocation, with the key that signed the version: it keeps a signature that verified, with the payload it signs, for `server.invocation_reads.cache_ttl_ms` (1 s by default), and reads the key and verifies again after that. A tampered bundle, a changed configuration, an unknown key or a revoked key all refuse to execute; a key rotation does not stop the versions signed before it.

### Revoking a signing key

A rotation keeps the replaced public key so that the versions it signed go on running. A key whose private half leaked must not keep them running: whoever holds it could have signed other code. Revoke it with `POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke`, which needs the action `cs:tenant:signing-key:revoke`. From then on:

- every version the key signed fails the verification the invoker runs before every invocation, with `CS_SIGNATURE_INVALID` (a caller that waits gets `400 CS_SIGNATURE_INVALID`, and queued work fails with it);
- a publish signed with it is refused with `400 CS_SIGNATURE_INVALID`;
- a revoked active key stays the active key, revoked, and signs nothing until the tenant rotates.

The revocation is permanent: a key revoked again keeps the time of its first revocation, and no route takes a revocation back. It is stored in the key's row of the tenant's key history, and in the active slot when it is the active key, so the invoker learns it when it reads the key again: at once in the `cs-server` process that revoked it, which forgets the signatures the keys of the tenant verified, and within `server.invocation_reads.cache_ttl_ms` (1 s by default) in every other process. A rotation that runs at the same time does not undo it. The first revocation is audited as `tenant.signing_key.revoke`.

To recover from a leaked key: rotate to a new key, revoke the leaked one, and publish again, signed with the new key, the versions it signed that must go on running; point their aliases at the new versions. Between the revocation and the new publishes, those versions do not run.

`plugins.signing.required` controls publish-time enforcement. The default is `false`, which records signatures when supplied but accepts unsigned publishes for backward compatibility. Operators flip the knob to `true` once every active tenant has rotated a signing key, after which unsigned publishes fail with `CS_SIGNATURE_MISSING`.

Every successful publish also produces a deterministic CycloneDX 1.5 SBOM that lists the runtime, every file inside the bundle with its SHA-256 hash, the bundle digest, the signing identity, and (after E5.01) every frozen import-map dependency. The SBOM is exposed at `GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom` and is the source of truth for vulnerability scanners and license audits.

The end-to-end mechanics — canonical-payload format, key rotation endpoints, SBOM determinism — live in [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

## Audit

The control plane emits a structured audit event for every successful control-plane mutation: function create/delete/draft, version publish, alias set, schedule create/update/delete, Cadence worker create/delete, signing-key rotate and revoke, egress-policy write. Events are emitted **after** the mutation is stored — phantom mutations are never logged.

The audit stream is configured through `plugins.audit`. Three sinks ship in tree: `stdout`, `codeq`, and HMAC-signed `webhook`. Sink failures do not roll back the mutation; the recorder logs a warning through the structured logger.

CefasDB also keeps each tenant's events for `cs_control.limits.activation_ttl_seconds`. The replay endpoint `GET /v1/tenants/{tenant}/audit?since=&actor=&action=&limit=&cursor=` pages over them, newest first. The endpoint enforces `cs:audit:read` and rejects cross-tenant requests at the authorize() layer. For long-term retention, operators consume the configured codeq topic or forward the webhook to their SIEM. The event schema and the long-retention plan live in [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

## Pre-deploy security checklist

The list below is the final gate operators run before opening a cluster to production traffic. Every item maps to an enforcement point in the codebase or in the deployment artifacts. Failures here block the launch.

### 1. Isolation

- [ ] `cs_invoker_pool.isolation.mode` is `process` (the default) on every process with the `invoker` role, unless the installation runs only code it trusts.
- [ ] `workers.max_inflight`, `isolation.spare` and `isolation.keep` fit the memory of the invoker's machine or container.
- [ ] `SOUS_FUNCTION_PROCESS` is not set in the environment of any Deployment.
- [ ] User code runs inside a per-runtime isolate (`cs-js` Goja, `cs-wasm` wazero, `cs-python` an interpreter in namespaces of its own).
- [ ] `cs-js` and `cs-wasm` code cannot import host filesystem modules.
- [ ] User code cannot spawn processes.
- [ ] User code cannot open raw sockets.
- [ ] User code cannot load native modules (`.so`, `.dll`, `.dylib`, Python C extensions).
- [ ] The Python subprocess runs `python3 -I -S` with a minimal inherited environment and an activation-deadline-bound context.
- [ ] `cs_invoker_pool.isolation.python` is `namespaces`, the default, on every Linux invoker that runs cs-python functions, and the log of its start has no warning about it.
- [ ] The kernel and the container's seccomp and AppArmor profiles let the server create user, mount, PID, network, IPC and UTS namespaces and mount in them: the invoker's `/readyz` says `cs-python: isolated in Linux namespaces`, and `cs_python_isolation_available` is 1. Its start log and `/readyz` say what was refused otherwise.
- [ ] No invoker runs as root with `cs_invoker_pool.isolation.python: none`: its start log has no warning that the interpreters run as root.
- [ ] `SOUS_PYTHON_SANDBOX` is not set in the environment of any Deployment.

### 2. Capability enforcement

- [ ] `cs.kv.*` validates key prefixes and the allowed operation set.
- [ ] `cs.codeq.publish` validates topic prefixes and refuses every topic that starts with `cs.`.
- [ ] `cs.http.fetch` validates the manifest `http.allowHosts` list.
- [ ] `cs.http.fetch` applies the per-tenant EgressPolicy after the manifest check.
- [ ] `cs.http.fetch` applies the private-IP block after the EgressPolicy check.
- [ ] `cs.env.get` returns `null` for names not in `VersionConfig.Secrets`.

### 3. Network controls

- [ ] The HTTP gateway (port 8081) is the only public ingress.
- [ ] The control plane (port 8080) is reachable only from tenant tooling networks (CLI, CI/CD).
- [ ] The invoker's listener (port 8082, with `POST /internal/v1/invoke`) is reachable only from the other Sous processes and from monitoring.
- [ ] CefasDB is reachable only from the Sous processes.
- [ ] Invokers reach CefasDB, codeQ, Tikti and Vault, plus the hosts functions may call; a NetworkPolicy denies every other egress.
- [ ] Pollers reach Cadence, CefasDB, codeQ, Tikti and the invoker only.
- [ ] Vault is reachable only from the processes with the `invoker` role.
- [ ] The metrics endpoints (`/metrics`) are reachable only from the monitoring namespace.

### 4. Token and role controls

- [ ] All external requests require a Tikti token.
- [ ] Every Sous process of the installation reads the same codeQ API key; a token of it is what the processes show each other.
- [ ] The codeQ tenant reserved for the installation has no members but the account of the installation's consumers: whoever can write to `cs.invoke` can run any function of any tenant, and whoever holds a token of the installation's key can call the invoker's internal endpoint.
- [ ] The installation's codeQ key has the scope `codeq:schedules:manage`, which schedules need, and not `codeq:admin`, which opens every administrative route of its tenant on codeQ; tenants' own codeQ keys have neither.
- [ ] The account that the installation's consumers sign in to Tikti with (`CS_CODEQ_WORKER_ACCOUNT`) is used for nothing else and has a role that allows `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result` and no more. Whoever holds its password can take the invocations of every tenant off `cs.invoke` and read their events; an account that administers the installation's tenant could also get a token that puts invocations there.
- [ ] Only the invoker has that account and the API key of the Tikti installation (`CS_TIKTI_API_KEY`). The control plane, the gateway and the Cadence poller start without them.
- [ ] The installation's credentials for CefasDB (`CS_CEFASDB_CREDENTIAL`) and codeQ (`CS_CODEQ_CREDENTIAL`, `CS_CODEQ_WORKER_ACCOUNT`) come from Kubernetes Secrets and are rotated before they expire.
- [ ] CefasDB runs with `-identity-jwks-url`; without it, it accepts every caller. `plugins.persistence.cefasdb.tls.enabled` is `true`.
- [ ] Each tenant's codeQ credentials are stored only in that tenant's secrets: its API key in `codeq/credential` and the account of its consumers in `codeq/worker`.
- [ ] Vault auth tokens are sourced from the `VAULT_TOKEN` environment variable, not from the YAML.
- [ ] Access tokens from Tikti have a short lifetime, because Sous accepts a revoked one until it expires.
- [ ] With Cadence, `cs_cadence_poller.tenant_domains` gives each tenant that binds workers its own domains, and `cs_cadence_bindings_unowned` is `0` on every poller.

### 5. Data controls

- [ ] CefasDB runs with `-fsync` and its TTL reaper on, and its data directory is backed up.
- [ ] Activation logs and results are stored under their tenant.
- [ ] The values of a version's secrets are replaced by `[redacted]` in activation logs and errors; functions do not return secrets in their results.
- [ ] Result truncation enforces `cs_invoker_pool.limits.max_result_bytes`.
- [ ] Log truncation enforces `cs_invoker_pool.limits.max_log_bytes` and stamps the `CS_LOG_LIMIT_EXCEEDED` sentinel.
- [ ] Activation records carry the `sampling_decision` field so operators can reconstruct retention choices.

### 6. DoS protection

- [ ] The gateway enforces `limits.max_body_bytes`, `limits.max_header_bytes`, `limits.max_query_bytes`.
- [ ] The gateway rate-limits by tenant (`rate_limits.tenant_rps`).
- [ ] The invoker enforces `workers.max_inflight` per process and `DefaultTenantMaxInflight` per tenant, and refuses callers that wait with `429` when there is no room.
- [ ] Versions carry a `memory_mb` that fits their function; with `mode: process` a function that passes it is ended alone.
- [ ] The Cadence poller enforces `limits.max_inflight_tasks_default` per binding.
- [ ] The retry policy is bounded (`retry.max_attempts` is at most 10; `retry.max_ms`).
- [ ] Schedule interval validation rejects sub-second schedules.
- [ ] DLQ topics are wired and consumed.

### 7. Supply-chain controls

- [ ] The control plane computes SHA-256 for every published bundle.
- [ ] The invoker verifies a bundle against its SHA-256 whenever it reads it from storage; a bundle that was read and checked is kept in the cache under that digest.
- [ ] Ed25519 publish-time signatures are recorded for every publish.
- [ ] `plugins.signing.required` is `true` for production clusters once tenants have rotated.
- [ ] The invoker re-verifies signatures before every invocation when `VersionRecord.Signature != nil`.
- [ ] A signing key whose private half may have leaked is revoked (`POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke`), and the versions it signed are published again with a new key.
- [ ] `cs:tenant:signing-key:rotate` and `cs:tenant:signing-key:revoke` are granted to the tenant's administrators only.
- [ ] Every published version has an associated CycloneDX SBOM.
- [ ] Container images pin base-image digests in the Helm values.
- [ ] `cs_control.publish.imports.allowed_mirrors` is either empty (no remote fetching) or restricted to operator-owned mirrors.

### 8. Observability and audit controls

- [ ] Metrics expose error rate, refusals, queue lag, inflight, and retry/DLQ counters.
- [ ] Logs include `request_id` and `activation_id` for correlation.
- [ ] The `traceparent` of an HTTP request is recorded in the trigger of its activation.
- [ ] `server.tracing.tenant_topics` is off, the default, unless the consumers of the tenants' topics may see the trace IDs of the invocations that publish to them.
- [ ] Audit events are routed to a long-retention sink (a SIEM webhook, or the codeq topic with a consumer that stores the events) — not just stdout.
- [ ] Audit events carry actor `sub`, action, resource, and outcome.
- [ ] Burn-rate alerts from `deploy/observability/alerts.rules.yaml` are loaded into Prometheus.
- [ ] Each alert's `runbook_url` annotation points at an operator-owned runbook.

## Cross-references

- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs that gate the controls on this page.
- [Operators Runbooks](Operators-Runbooks) — incident playbooks for security events (signing-key compromise, audit-sink drop).
- [Operators Observability](Operators-Observability) — the signals that surface security failures (`CS_RUNTIME_CAPABILITY_DENIED`, `CS_EGRESS_DENIED`, `CS_AUTHZ_RESOURCE_MISMATCH`).
- [Tikti IAM](Enabled-Services-Tikti-IAM) — authentication and authorization.
- [Vault Secrets](Enabled-Services-Vault-Secrets) — production secret provider.
- [Signing and SBOM](Managing-Functions-Signing-and-SBOM) — Ed25519 signing and CycloneDX SBOM generation.
- [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) — long-term audit retention.
- `internal/runtime/egress/policy.go` — egress matcher implementation.
- `internal/runtime/runner.go` — private-IP block list.
