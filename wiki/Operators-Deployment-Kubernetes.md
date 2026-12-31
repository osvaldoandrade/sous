# Operators: Deployment (Kubernetes)

You deploy Sous on Kubernetes with the Helm chart in `deploy/helm/code-sous`. The chart runs one image, the Sous server `cs-server`, as one Deployment for each role. It does not install the services Sous needs, an Ingress or your secrets: you provide those.

## Before you start

You need, reachable from the cluster:

- **Tikti**, which issues the access tokens. See [Tikti IAM](Enabled-Services-Tikti-IAM).
- **CefasDB**, the database. See [Provision CefasDB and codeQ](#provision-cefasdb-and-codeq).
- **codeQ**, the task queue. See the same section.
- **Two Tikti API keys** of the tenant reserved for this installation: one for CefasDB and one for codeQ. [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ#creating-the-credentials) explain how to create them.
- **Cadence**, only if your tenants use Cadence triggers.

On your machine you need `helm`, `kubectl` and a checkout of the repository.

## Install

1. Copy the chart's values and edit the copy:

   ```bash
   cp deploy/helm/code-sous/values.yaml values-prod.yaml
   ```

   Set at least these:

   | Value | Set it to |
   |---|---|
   | `image.tag` | A release tag, such as `v1.2.3`. The default is `latest` |
   | `config`: `plugins.authn.tikti.issuer_url` | The base URL of your Tikti |
   | `config`: `plugins.persistence.cefasdb.addr` | CefasDB's gRPC address |
   | `config`: `plugins.messaging.codeq.base_url`, `worker_stream_addr`, `producer_stream_addr` | codeQ's addresses |
   | `config`: `plugins.secrets` | Your Vault. Without it, the driver is `memory` with nothing in it, so functions have no secrets and tenants have no codeQ queues |

2. Render the chart and read the result:

   ```bash
   helm template code-sous deploy/helm/code-sous --values values-prod.yaml
   ```

3. Install it:

   ```bash
   helm upgrade --install code-sous deploy/helm/code-sous --values values-prod.yaml
   ```

   The chart creates the namespace `code-sous-system`. The pods do not start yet, because their Secrets are missing.

4. Create the two Secrets from the files that hold the API keys:

   ```bash
   kubectl create secret generic cs-cefasdb -n code-sous-system --from-file=credential=./cefasdb.credential
   kubectl create secret generic cs-codeq -n code-sous-system --from-file=credential=./codeq.credential
   ```

5. Watch the pods until they are ready, then [verify the deployment](#verify-the-deployment):

   ```bash
   kubectl -n code-sous-system get pods
   ```

## What the chart creates

| Resource | Content |
|---|---|
| Namespace | `code-sous-system`, from the value `namespace` |
| Deployments | One for each role with at least one replica |
| Services | One ClusterIP Service for each Deployment, with the same name and port |
| ConfigMap `cs-config` | The server's configuration, mounted in every pod at `/etc/code-sous` |
| PodDisruptionBudgets | One for each Deployment, with `minAvailable: 1` |
| HorizontalPodAutoscalers | `cs-http-gateway` and `cs-invoker-pool` |
| NetworkPolicy `code-sous-default` | Allows all traffic. [Restrict it](#restrict-network-traffic) in production |

The Deployments differ only in the `--roles` argument, the port and the number of replicas:

| Deployment | Role | Port | Replicas by default |
|---|---|---|---|
| `cs-control` | `control`: the API that publishes and manages functions | 8080 | 2 |
| `cs-http-gateway` | `gateway`: receives the HTTP calls to functions | 8081 | 3 |
| `cs-invoker-pool` | `invoker`: runs the functions | 8082 | 10 |
| `cs-cadence-poller` | `cadence`: takes tasks from Cadence | 8084 | 0 |

A role with 0 replicas gets no Deployment, Service or PodDisruptionBudget.

There is no scheduler Deployment. codeQ produces the ticks of schedules on the topic `cs.schedule`, `cs-control` keeps codeQ's rules in line with the schedules, and `cs-invoker-pool` runs the functions. The server ignores the settings under `cs_scheduler`. If you upgrade an installation that had a scheduler, see [Migrations](Operators-Migrations#one-server-binary-direct-invocation-and-schedules-on-codeq).

**The namespace is not a tenant.** All tenants share the installation's pods, and Sous keeps tenants apart inside the application. See [Architecture](Operators-Architecture). The chart has no value that turns the Namespace off: to manage it yourself, remove `templates/namespace.yaml`.

## Configure

### The configuration file

The value `config` is the server's configuration file, as one block of text. The chart copies it into the ConfigMap `cs-config`, and every role reads the same file. That way all roles agree on the addresses, the table prefix and the topic names. [Configuration Reference](Operators-Configuration-Reference) lists every setting.

Things to know:

- **An override replaces the whole block.** `config` is text, so Helm cannot merge it, and `--set` cannot change one setting inside it. A values file that sets `config` must contain all of it. Other values, such as `replicas` and `image.tag`, merge as usual, and you can pass `--values` more than once.
- **A changed configuration does not restart the pods.** The server reads the file when it starts. After `helm upgrade`, run `kubectl -n code-sous-system rollout restart deployment`.
- **The namespace appears twice.** `cs_invoker_pool.url` contains it: `http://cs-invoker-pool.code-sous-system.svc.cluster.local:8082`. If you change the value `namespace`, change this address too. Without `cs_invoker_pool.url`, a process that does not have the `invoker` role does not start.
- **Ports appear twice.** The values under `service` set the ports of the Services and the probes. `cs_control.http.addr` and its siblings in `config` set where the server listens. Change both.
- **The chart has no configuration per Deployment.** For that you need a fork or a patch, such as Kustomize or a Helm post-renderer.

### Secrets

The chart reads two Secrets and creates neither. Every Deployment uses both:

| Secret | Value that names it | Variable in the pod | Opens |
|---|---|---|---|
| `cs-cefasdb`, key `credential` | `cefasdbCredentialSecret` | `CS_CEFASDB_CREDENTIAL` | The installation's tables in CefasDB |
| `cs-codeq`, key `credential` | `codeqCredentialSecret` | `CS_CODEQ_CREDENTIAL` | The installation's codeQ queues |

The codeQ key needs these scopes:

- **The four worker scopes, by name:** `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`. They let the invoker take queued work. `codeq:admin` does not include them. See [What the scopes open](Enabled-Services-codeQ#what-the-scopes-open).
- **`codeq:schedules:manage`**, because the installation's queues hold the schedules of all tenants. Without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE`. A key with `codeq:admin` instead of this scope also works.

The Deployments also use tokens of this key to recognize each other when they call the invoker, so they need no other shared secret.

The server reads its other secrets from the configuration file, which is in a ConfigMap. Keep them out of it:

- **Vault token:** leave `plugins.secrets.vault.token` empty and set the environment variable that `token_env` names, `VAULT_TOKEN` by default. The chart has no value for extra variables, so add it with a patch.
- **Anything else**, such as `plugins.audit.hmac_secret`: put a placeholder in `config` and replace it when the pod starts, with an init container or a sidecar.

External Secrets Operator, Sealed Secrets and the Vault Agent can all supply these values.

### Image

Every Deployment runs `{image.repository}/cs-server:{image.tag}`, by default `ghcr.io/osvaldoandrade/sous/cs-server:latest`. In production, pin the tag. With `latest`, two pods can run different versions, and you cannot roll back by tag. To pin the digest too, write both in the tag: `v1.2.3@sha256:<digest>`.

For a private registry, add `imagePullSecrets` with a patch or on the namespace's service account. The chart has no value for it.

To build the image yourself:

```bash
docker build -f deploy/codecloud-local.Dockerfile -t <registry>/cs-server:<tag> .
```

The image contains the static binary `/app/cs-server` on `gcr.io/distroless/static-debian12:nonroot` and nothing else: no shell, no `curl`, no `python3`. The container's arguments choose the role, so one image serves every Deployment.

### Resources

The chart sets no CPU or memory requests or limits. It has a value `resources`, but no template uses it, so add them with a patch. The autoscalers also need this: they target a percentage of the CPU request.

Starting points for each replica:

| Deployment | CPU request | Memory request | CPU limit | Memory limit |
|---|---|---|---|---|
| `cs-control` | 250m | 256Mi | 1 | 512Mi |
| `cs-http-gateway` | 500m | 512Mi | 2 | 1Gi |
| `cs-invoker-pool`, for `cs-js` functions | 1 | 1Gi | 4 | 4Gi |
| `cs-cadence-poller`, for activities | 250m | 256Mi | 1 | 512Mi |
| `cs-cadence-poller`, for workflows | 1 | 256Mi | 4 | 512Mi |

The invoker's memory depends on your functions: see [cs-invoker-pool](#cs-invoker-pool).

The pods store nothing on disk and need no PersistentVolume. `readOnlyRootFilesystem: true` works for all of them, with one exception: an invoker that runs `cs-python` functions needs a writable temporary directory.

## The Deployments

### cs-control

Run two replicas in production, so that a rolling update or the loss of one pod does not interrupt the API. One is enough for development.

There is no leader. Every replica serves requests, and conditional writes in CefasDB protect what must happen only once. Every replica also compares codeQ's schedule rules with the stored schedules once a minute, and repairs only the rules that differ.

### cs-http-gateway

This is the Service that receives your users' traffic. It scales horizontally, from 3 to 30 replicas by default.

Size it for the requests in flight. Each one holds its body in memory and a connection to the invoker for as long as the function runs. The number is bounded by the tenant's request rate (`tenant_rps`) times the function's timeout.

### cs-invoker-pool

The invoker is the only Deployment that runs user code, so its size decides the capacity of the installation. It takes work in two ways:

- **Synchronous calls**, whose caller waits. The other Deployments send them to `POST /internal/v1/invoke`, which accepts only tokens of the installation's own codeQ key.
- **Queued work**, which it claims from codeQ: asynchronous API calls, schedule ticks and subscription messages.

These limits apply to each replica:

| Limit | Setting | Chart value |
|---|---|---|
| Invocations at once | `cs_invoker_pool.workers.max_inflight` | 2048 |
| Consumers of queued API calls | `cs_invoker_pool.workers.threads` | 32 |
| Invocations at once for one tenant | Environment variable `CS_INVOKER_TENANT_INFLIGHT`, added with a patch | 64 |
| Runs at once of one version | The version's `max_concurrency` | |

When a replica or a tenant's share is full, a synchronous call fails with `429`. Queued work goes back to its queue and waits there.

**Memory.** Each function runs in its own process, inside the invoker's container (`cs_invoker_pool.isolation`, with `mode: process`, `spare: 4` and `keep: 32`). The invoker starts its own binary again for each process, so you add nothing to the image. Plan for this:

- A running function holds up to its version's `memory_mb`. The spare and kept processes wait beside it. All count against the container's memory limit.
- 2048 invocations at once need far more than 4Gi. Lower `workers.max_inflight` to what the limit holds, or raise the limit. [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) has the formula.
- A `cs-wasm` function can use up to 256 MB for its runtime, on top of `memory_mb`.
- `mode: none` runs the functions inside the invoker. `cs-js` functions then have no memory limit.

**When the container runs out of memory**, the kernel should end a function and not the invoker. For that, each function process raises its `oom_score_adj` to 500. The pod's quality-of-service class decides whether it works:

| Pod | What the kernel ends first |
|---|---|
| Guaranteed (requests equal to limits), or Burstable with a larger memory request than below | The function processes |
| Burstable, with a memory request below half of the node's memory | Whatever uses the most memory: the invoker already has a value above 500, and the function processes keep it |
| BestEffort | Whatever uses the most memory, for the same reason: the value is 1000 |

**`cs-python` functions do not run in the shipped image**, which has no `python3`. They fail with the error type `RuntimeUnavailable`, and the invoker says so in its log when it starts. To run them:

1. Build an invoker image with `python3` on its `PATH`.
2. Allow the pod to create Linux namespaces: see [cs-python and its namespaces](#cs-python-and-its-namespaces).
3. Add memory for each running or kept interpreter: the interpreter itself, the files of its bundle, and up to `cs_invoker_pool.limits.python_scratch_mb` that the function writes.

**Ordered subscriptions.** Every replica consumes every enabled subscription. With several replicas, more than one consumer takes the messages of an `ordered` subscription. If you depend on the order, run a single invoker replica. Even then, a message that fails or finds no room comes back after later ones.

### cs-python and its namespaces

By default (`cs_invoker_pool.isolation.python: namespaces`), the invoker isolates each `cs-python` interpreter in its own user, mount, PID, network, IPC and UTS namespaces. [Security](Operators-Security#the-runtimes) explains what this protects. The node and the pod must let an unprivileged process create them:

| Layer | What it must allow |
|---|---|
| Kernel | User namespaces: `user.max_user_namespaces` above 0. On nodes that restrict them to programs named by AppArmor, as Ubuntu 24.04 does, set `kernel.apparmor_restrict_unprivileged_userns=0` or load a profile that allows them |
| seccomp | `clone` and `unshare` with the namespace flags, `mount`, `umount2` and `pivot_root`. Kubernetes applies a profile only if the pod or the kubelet's `seccompDefault` asks for `RuntimeDefault`. Whether that profile allows these calls depends on the container runtime and its version; Docker's does |
| AppArmor | `mount`. The default profile of the container runtime (`cri-containerd.apparmor.d` or `docker-default`) refuses it. This is the usual reason why `cs-python` is not isolated on Kubernetes |

#### Check an invoker

The invoker tries the isolation once, when it starts. Read the result:

```bash
kubectl -n code-sous-system logs deploy/cs-invoker-pool | grep cs-python
kubectl -n code-sous-system port-forward deploy/cs-invoker-pool 8082:8082 &
curl -s http://127.0.0.1:8082/readyz
```

| | Isolation works | Isolation refused |
|---|---|---|
| Last line of `/readyz` | `cs-python: isolated in Linux namespaces` | Begins with `cs-python: isolation unavailable` |
| `cs_python_isolation_available` | 1 | 0 |
| Log | One line at level `info` | One line at level `error`, which begins `cs-python: the interpreters cannot be isolated on this invoker`. It says what was refused and what to change. Under AppArmor's default profile the reason is `making the mounts private: permission denied` |
| `cs-python` functions | Run | Fail with `IsolationUnavailable` until you change the pod and restart it |

The pod stays ready in both cases, because `cs-js` and `cs-wasm` functions run.

#### Change the AppArmor profile

The value `appArmorProfile.invokerPool` sets the profile of the invoker's container. The other Deployments keep the runtime's default.

| Value | Effect |
|---|---|
| `""` (default) | The runtime's default profile, which refuses the mounts |
| `Localhost/<name>` | Your own profile, loaded on every node that can run the invoker. Typically it is the runtime's default plus rules for `mount`, `umount`, `pivot_root` and, where the node restricts them, `userns`. The Pod Security Standards `baseline` and `restricted` accept it |
| `Unconfined` | No AppArmor for the invoker's container. `baseline` and `restricted` refuse it |
| `RuntimeDefault` | The runtime's default profile, by name |

```bash
helm upgrade --install code-sous deploy/helm/code-sous --values values-prod.yaml --set appArmorProfile.invokerPool=Unconfined
```

> **Warning:** `Unconfined` removes AppArmor from the container where functions run. The namespaces, the process of each function, its limits and the host's checks still apply.

Any other value makes the render fail. On Kubernetes 1.30 and later the chart sets `securityContext.appArmorProfile`. On earlier versions it sets the annotation `container.apparmor.security.beta.kubernetes.io/cs-invoker-pool`. Helm reads the version from the cluster; `helm template` takes it from `--kube-version`.

These profiles have not been tried on a cluster. The start check was tested in Docker, with a seccomp profile that refuses `mount`, and the chart was rendered for Kubernetes 1.28 to 1.32.

If you run only code that you trust, you can set `cs_invoker_pool.isolation.python: none` instead. The invoker then logs a warning when it starts, and another if the container runs as root. The shipped image does not run as root.

### cs-cadence-poller

The poller is off by default. To turn it on, change three things:

1. `replicas.cadencePoller`: 2 is a good start.
2. `cs_cadence_poller.cadence.addr` in `config`: the gRPC API of the Cadence frontend, such as `cadence-frontend:7833`. The role does not start without it. The invokers read it too, to record heartbeats.
3. `cs_cadence_poller.tenant_domains` in `config`: the Cadence domains of each tenant, such as `acme: [orders, billing]`. A tenant you leave out has no domain, and the poller ignores a binding to a domain that its tenant does not own. See [Domains](Event-Sources-Cadence-Activities#domains).

A **worker binding** connects a Cadence task list to functions. Every replica polls every binding, so for each binding you get:

- `replicas × pollers.activity` long polls;
- `replicas × limits.max_inflight_tasks` activities in flight.

Workflows run inside the poller, which is why it needs more CPU for them. The poller has no autoscaler, because long polls use little CPU. Scale it by hand, by the number of bindings and the poll latency.

## Expose the gateway

The Services are ClusterIP and the chart has no Ingress. To receive outside traffic, put your Ingress controller in front of `cs-http-gateway` on port 8081, or patch that Service to `LoadBalancer` or `NodePort`. You choose where TLS ends.

## Restrict network traffic

The value `networkPolicy.mode` chooses the policies of the chart. They work only on a cluster whose network provider enforces them.

| Mode | What the chart creates |
|---|---|
| `open`, the default | One policy, `code-sous-default`, that allows all traffic in and out |
| `restricted` | One policy for each Deployment, that allows in only what you name. Outgoing traffic stays open |
| `none` | Nothing. Apply your own policies |

Kubernetes adds policies together, so a stricter policy beside `code-sous-default` has no effect: leave the mode `open` first.

With `restricted`, name who reaches each port:

```yaml
networkPolicy:
  mode: restricted
  from:
    httpGateway:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: ingress-nginx
    control:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: platform
    metrics:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: monitoring
```

- An empty list lets nobody in. All three are empty by default.
- The invoker takes calls from the other Sous pods without being named.
- Set `server.metrics.addr` in `config` as well. Without it, the peers in `metrics` reach the whole port of each role, because `/metrics` is on it.

To restrict outgoing traffic too, add your own egress policies beside `restricted`, or use `none`. These tables list what Sous needs.

**Ingress to allow:**

| To | From |
|---|---|
| `cs-http-gateway` | The Ingress controller's namespace only |
| `cs-invoker-pool`, port 8082 | `cs-control`, `cs-http-gateway` and `cs-cadence-poller` |
| `cs-control`, `cs-cadence-poller` | The platform's namespace only |

Prometheus also needs the port of `server.metrics.addr` on each pod or, without that setting, the port of each role.

**Egress to allow:**

| From | To |
|---|---|
| Every Deployment | CefasDB's gRPC port |
| Every Deployment | codeQ: its HTTP port and, if configured, its worker and producer streams |
| Every Deployment | Tikti, for access tokens and, except `cs-cadence-poller`, its signing keys |
| `cs-invoker-pool` | Vault, for the functions' secrets and the tenants' codeQ keys |
| `cs-invoker-pool` | The outside hosts that your functions call |
| `cs-invoker-pool`, `cs-cadence-poller` | The Cadence frontend, if you use Cadence |
| `cs-control` | The audit webhook and the import mirrors, if configured |
| Every Deployment | The trace collector, if configured |

## Availability and scaling

### Probes

Every role serves both probes on its own port:

- **`/healthz`** (liveness) returns 200 while the process is alive. It checks no dependency.
- **`/readyz`** (readiness) returns 200 when the role can use the services it needs.

| Deployment | `/readyz` needs |
|---|---|
| `cs-http-gateway`, `cs-invoker-pool` | CefasDB and Tikti |
| `cs-control`, `cs-cadence-poller` | CefasDB, Tikti and codeQ |

Synchronous calls do not use codeQ, so a codeQ outage does not stop HTTP traffic. It does take `cs-control` out of its Service.

The chart leaves the probe timing at the Kubernetes defaults: period 10 s, timeout 1 s, failure threshold 3. For faster failover, patch a shorter period and a lower threshold.

### Autoscaling

| Deployment | Minimum | Maximum | Target |
|---|---|---|---|
| `cs-http-gateway` | `replicas.httpGateway` (3) | 30 | 70% CPU |
| `cs-invoker-pool` | `replicas.invokerPool` (10) | 50 | 70% CPU |

CPU is a poor signal when functions mostly wait for other services, and for the gateway, which mostly waits for the invoker. Better signals are:

- for the gateway, the request rate or a latency percentile;
- for synchronous calls on the invoker, `cs_invoker_inflight` and `cs_invoker_refused_total`;
- for queued API calls, `cs_invoker_queue_lag_seconds`.

To scale on them, install a metrics adapter such as KEDA or Prometheus Adapter and patch the autoscaler. The chart includes neither.

### Updates and node drains

The chart keeps the Kubernetes default strategy: RollingUpdate with `maxSurge: 25%` and `maxUnavailable: 25%`. Kubernetes rounds the first up and the second down:

| Deployment | Extra pods | Pods that can be missing |
|---|---|---|
| `cs-control`, 2 replicas | 1 | 0 |
| `cs-http-gateway`, 3 replicas | 1 | 0 |
| `cs-invoker-pool`, 10 replicas | 3 | 2 |

The PodDisruptionBudgets protect against evictions, such as a node drain. `minAvailable: 1` guarantees only one running pod of each Deployment. For a large invoker pool, raise it: `minAvailable: "75%"` keeps at least 15 of 20.

### When a pod stops

1. The server stops accepting requests. Its queue consumers take no new messages.
2. Work in progress gets up to `server.shutdown_grace_ms` to finish: 30 seconds in the chart's values, 10 by default in the server.
3. The invoker takes up to 5 more seconds to write the activations it still holds, for functions whose durability is `async`.
4. Kubernetes kills the pod after `terminationGracePeriodSeconds`, 40 in the chart.

If your synchronous functions run longer than 30 seconds, raise both values together and keep the second one higher. A function's `timeout_ms` can be up to 15 minutes.

When a pod is killed, the caller of a synchronous call gets an error and must repeat it. codeQ delivers queued work again after its lease ends, and another replica runs it. The function can therefore run twice.

## Provision CefasDB and codeQ

Run each in its own namespace, with a Service the Sous pods can reach. The chart's default addresses are examples:

| Service | Default address in `config` |
|---|---|
| CefasDB | `cefasdb.default.svc.cluster.local:9090`, with TLS |
| codeQ, HTTP | `http://codeq.default.svc.cluster.local:80` |
| codeQ, worker and producer streams | `codeq.default.svc.cluster.local`, ports `9091` and `9092` |

**CefasDB:**

- Deploy the release pinned in `hack/stack/versions.env`, as a StatefulSet with **one** replica and a PersistentVolume. More replicas are not supported.
- Run it with `-fsync` and the TTL reaper on, and let it trust the same Tikti as Sous.
- Sous is down while this pod restarts. Protect it from eviction, and back up its data: see [CefasDB backup and restore](Operators-Administrative-Operations#cefasdb-backup-and-restore).

[CefasDB](Enabled-Services-CefasDB) has the options, the credential and the capacity.

**codeQ:**

- Deploy the version that `hack/stack/versions.env` names as `CODEQ_REF`, from the [codeQ repository](https://github.com/osvaldoandrade/codeq). Older versions are not supported: see [Which codeQ](Enabled-Services-codeQ#which-codeq).
- Give it persistent storage, and let it trust the same Tikti as Sous.
- Do not set `allowProducerAsWorker`. codeQ does not start with it.
- Open its gRPC streams (`workerStreamAddr`, `producerStreamAddr`) and expose their ports. If you do not, remove `worker_stream_addr` and `producer_stream_addr` from `config`: Sous then uses the HTTP API.
- You do not create topics.

[codeQ](Enabled-Services-codeQ) has the settings and the credentials.

## Observe

- **Metrics:** every pod serves Prometheus metrics at `/metrics` on the port of its role. With `server.metrics.addr` in `config`, only that port serves them, and the chart names it `metrics` on every pod. The chart has no ServiceMonitor or PodMonitor. Add a PodMonitor for each Deployment.
- **Logs:** every pod writes JSON lines to standard output.
- **Traces:** off by default. To turn them on, set `server.tracing.endpoint` to an OTLP/gRPC receiver. See [Tracing](Operators-Observability#tracing). Even without tracing, the gateway copies a request's W3C `traceparent` header into the activation's trigger.

[Observability](Operators-Observability) lists the series, the dashboards and the alerts.

## Verify the deployment

1. All pods are ready: `kubectl -n code-sous-system get pods`. By default you see three Deployments, or four with the Cadence poller.
2. Every Service has endpoints: `kubectl -n code-sous-system get endpoints`.
3. `cs-control` accepts an authenticated request. Forward its port and log in with a tenant's API key:

   ```bash
   kubectl -n code-sous-system port-forward deploy/cs-control 8080:8080 &
   cs auth login --api-url http://localhost:8080 --credential-file <tenant-key-file>
   cs auth whoami
   ```

4. Publish a small function and call it through `cs-http-gateway`, as in [Getting Started](Developers-Getting-Started). This tests Tikti, CefasDB, the call from the gateway to the invoker, and the run itself.
5. Call it again with `cs invoke --async --wait`. This adds codeQ.
6. Create a schedule. After its first slot, `cs_schedule_ticks_total` grows on an invoker pod.
7. If your invoker image has `python3`, [check the isolation](#check-an-invoker).

If a step fails:

| Symptom | Cause |
|---|---|
| A pod does not start and names a missing Secret | Create `cs-cefasdb` and `cs-codeq` in the pods' namespace |
| The gateway returns `503 CS_INVOKER_UNAVAILABLE` | It cannot reach the invoker at `cs_invoker_pool.url`, or the invoker refuses its token |
| An asynchronous call stays `queued`, and an invoker's log has `cannot consume topic` with `forbidden` | codeQ refuses the consumers, for example because the key names no worker scope. `/readyz` does not show this. See [What the scopes open](Enabled-Services-codeQ#what-the-scopes-open) |
| Creating a schedule returns `503 CS_CODEQ_UNAVAILABLE` and names `codeq:schedules:manage` | The codeQ key lacks that scope |

[Runbooks](Operators-Runbooks) covers failures in a running installation.

## Upgrade and roll back

1. Read the release notes and [Migrations](Operators-Migrations) for the versions you cross.
2. For a major version, try the upgrade outside production first.
3. Set `image.tag` and run `helm upgrade`. All Deployments move to the new version together.

| Release | What it can change |
|---|---|
| Patch | Bug fixes only. Stored records, queue messages and the REST API stay as they are |
| Minor | Can add fields, endpoints and settings. Existing clients keep working |
| Major | Can break compatibility, and can need a migration |

To roll back a patch or a minor version, set the older tag and run `helm upgrade` again. This is generally safe; check the rollback rules in [Migrations](Operators-Migrations). Going back across a major version needs more, such as restoring an older CefasDB backup.

## Uninstall

```bash
helm uninstall code-sous
```

Run it in the Helm namespace where you installed the release. That is your current namespace, unless you passed `-n` to `helm upgrade --install`.

> **Warning:** This also deletes the Namespace that the chart created, with everything in it, including the Secrets `cs-cefasdb` and `cs-codeq`. Keep copies of the keys.

CefasDB and codeQ are not touched, so a new installation finds the same functions and queues. To delete the state too, delete their volumes.

## Next steps

- [Configuration Reference](Operators-Configuration-Reference): every setting in `config`.
- [Capacity and Limits](Operators-Capacity-and-Limits): how to size the invokers.
- [Security](Operators-Security): what Sous protects and what it does not.
- [Administrative Operations](Operators-Administrative-Operations): backups and credential rotation.
- [Runbooks](Operators-Runbooks): what to do when something fails.
