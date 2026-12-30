# Operators: Deployment (Kubernetes)

The canonical Kubernetes packaging for Sous is the Helm chart at deploy/helm/code-sous. Sous is one server binary, `cs-server`, whose `--roles` flag chooses what a process does. The chart renders one Deployment per role, each running the same image with a different role, a single ConfigMap holding the YAML config, a Service per Deployment for in-cluster routing, PodDisruptionBudgets to protect availability during rolling updates, HorizontalPodAutoscalers for the two Deployments that benefit from autoscaling, a NetworkPolicy scaffold, and a Namespace. The chart is intentionally minimal — it covers what every Sous deployment needs and leaves operator-specific concerns (Ingress controller choice, secret injection, image registry, the database and the queue) to overlays or upstream charts.

This page walks through each rendered resource, the replica strategy and resource sizing per Deployment, the probe and rolling-update configuration, and the operational concerns that ship outside the chart (image pinning, registry credentials, CefasDB and codeQ provisioning). It assumes the operator is familiar with Kubernetes objects at the level of `kubectl explain Deployment` and is comfortable rendering Helm charts with `helm template`.

The chart's metadata lives at deploy/helm/code-sous/Chart.yaml; the values surface at deploy/helm/code-sous/values.yaml; the templates render from deploy/helm/code-sous/templates/. The chart version (`0.1.0`) and the appVersion (`0.1.0`) are pinned in Chart.yaml and should be bumped on each operator release.

## Namespace

The chart creates one namespace (`code-sous-system` by default; configurable via `.Values.namespace`) and runs every platform pod in it. Tenants do not map to namespaces — tenancy is enforced inside the application by URL paths, principal checks, and the keys of stored records (see [Operators: Architecture](Operators-Architecture)). The namespace exists for operational isolation: separate RBAC, separate quotas, separate NetworkPolicy.

The namespace resource is rendered by deploy/helm/code-sous/templates/namespace.yaml. Operators who manage namespaces through an external mechanism (cluster-admin tooling, GitOps namespace controller) can disable the chart's namespace creation by templating with `--namespace ... --create-namespace=false` and removing the namespace.yaml template, or by skipping the chart's namespace and applying their own.

## Deployments

The chart renders four Deployments, one per role of the server. The template at deploy/helm/code-sous/templates/deployments.yaml iterates over a list of `{name, role, port, replicas}` tuples and produces a Deployment + Service pair for each. All four run the same image, `{repository}/cs-server:{tag}` (`.Values.image.repository`, `.Values.image.tag`), with the same pull policy (`.Values.image.pullPolicy`) and the same configuration mount (a ConfigMap named `cs-config` mounted at `/etc/code-sous`). They differ in the container's arguments: `--config /etc/code-sous/config.yaml --roles <role>`.

| Deployment | Role | Port |
| --- | --- | --- |
| `cs-control` | `control` | 8080 |
| `cs-http-gateway` | `gateway` | 8081 |
| `cs-invoker-pool` | `invoker` | 8082 |
| `cs-cadence-poller` | `cadence` | 8084 |

A Deployment whose replica count is 0 is left out, with its Service and its PodDisruptionBudget. There is no scheduler Deployment: codeQ produces the ticks of schedules, and the invoker runs them.

The Deployments without the `invoker` role reach the invoker through its Service. The address is `cs_invoker_pool.url` in the rendered config, `http://cs-invoker-pool.code-sous-system.svc.cluster.local:8082` in the default values. The address is written out in `.Values.config`, so an installation that changes `.Values.namespace` changes it there too. A process without the `invoker` role refuses to start when the setting is missing.

### cs-control

The control plane runs at 1-2 replicas. The recommendation is 2 for production (so a rolling update or a single-pod failure does not interrupt the API surface) and 1 for dev/CI. The control plane has no leader election: every replica serves requests, and whatever may happen only once is a conditional write in CefasDB. Every replica also runs the reconciliation that keeps codeQ's schedule rules in line with the schedule records, once a minute; a rule that is already as its record says is left alone.

The default port is 8080 (`.Values.service.control`). The Deployment exposes a readiness probe at `GET /readyz` and a liveness probe at `GET /healthz`. Both probes are configured with default timing in the chart — operators can override via a strategic merge patch if they need tighter or looser bounds.

Resource sizing is the operator's responsibility. The chart's `.Values.resources` is empty by default. A reasonable starting point for `cs-control` is 250m CPU request, 256Mi memory request, 1 CPU limit, 512Mi memory limit. The control plane is low-throughput; this sizing should comfortably handle thousands of mutations per minute.

### cs-http-gateway

The gateway runs at 3 replicas by default and scales horizontally. It is the public-facing service: external load balancers point at the `cs-http-gateway` Service in the cluster. The default port is 8081.

The gateway's HPA (deploy/helm/code-sous/templates/hpa.yaml) targets 70% CPU utilization with min replicas equal to `.Values.replicas.httpGateway` (3) and max replicas of 30. CPU-only autoscaling is the v0.1 default; operators should layer a request-rate or latency-percentile metric for production workloads, since the gateway spends most of a request waiting for the invoker. The chart does not configure custom metrics adapters; operators using KEDA or Prometheus Adapter wire those separately and patch the HPA.

Resource sizing for the gateway should account for the requests in flight. Each one holds a goroutine, its body in memory, and one HTTP connection to the invoker for as long as the function runs; the number in flight is bounded by the product of `tenant_rps` and the function timeout. A reasonable starting point is 500m CPU request, 512Mi memory request, 2 CPU limit, 1Gi memory limit per replica.

### cs-invoker-pool

The invoker runs at 10 replicas by default and is the workhorse of the data plane. It is the only Deployment that runs user code, so its sizing dominates capacity planning. The default port is 8082. Besides `/healthz`, `/readyz`, and `/metrics` it serves `POST /internal/v1/invoke`, where the other Deployments send the invocations whose callers wait. The endpoint accepts only tokens of the installation's own codeQ key, and the invoker does not serve external traffic. The invoker also consumes the queued work from codeQ: asynchronous API calls, the ticks of schedules, and the messages of subscriptions. It is the only Deployment that does, and so the only one that holds the account its consumers sign in with (see [Secrets](#secrets)).

The invoker's HPA targets 70% CPU utilization with min replicas equal to `.Values.replicas.invokerPool` (10) and max replicas of 50. CPU-only autoscaling is a reasonable v0.1 default for CPU-bound workloads. For I/O-bound functions the invoker's own metrics are the better signal: `cs_invoker_inflight` and `cs_invoker_refused_total` for the calls whose callers wait, and `cs_invoker_queue_lag_seconds` for the work on `cs.invoke`. The chart leaves these metrics unwired; operators add them via an HPA strategic merge patch once the metrics pipeline is in place.

Resource sizing for the invoker is workload-dependent. Each replica runs `cs_invoker_pool.workers.threads` consumers of `cs.invoke` (32 in the chart's values) and holds a place for at most `cs_invoker_pool.workers.max_inflight` invocations at once (2048 in the chart's values). A caller that waits is refused with `429` when a replica has no place left, so the sum over the replicas is the room the installation has for synchronous calls. The limits are per replica: `max_inflight`, the tenant's share (64 by default, `CS_INVOKER_TENANT_INFLIGHT`), and a version's `max_concurrency`. For cs-js workloads, a reasonable starting point is 1 CPU request, 1Gi memory request, 4 CPU limit, 4Gi memory limit per replica. A cs-wasm function's process may take up to 256 MB for the runtime besides the function's `memory_mb`, so cs-wasm workloads want larger memory limits. There is no sizing for cs-python workloads on the shipped image, because it cannot run them (see below).

The chart's values run functions in processes of their own (`cs_invoker_pool.isolation` with `mode: process`, `spare: 4`, `keep: 32`). Nothing has to be added to the image or the pod for that: the invoker starts its own `/app/cs-server` again for each function, and the function processes are children of the invoker in the same container. They count against the container's memory limit. Each running function holds a process with up to its version's `memory_mb`, and the spare and kept processes wait beside them. A replica whose 2048 places were all in use would need far more than 4Gi; lower `workers.max_inflight` to what the memory limit holds, by the bound in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function), or raise the limit. `mode: none` runs the functions inside the invoker instead, without a memory limit for cs-js functions.

A function process raises its `oom_score_adj` to 500, so that the kernel ends it before the invoker when the container runs out of memory. Where the value it inherited is already higher it keeps that, since a process without privileges cannot lower it. The kubelet sets that value by the pod's quality-of-service class: 1000 for BestEffort pods, and above 500 for Burstable pods whose memory request is less than half of the node's memory. In such pods the function processes and the invoker have the same value, and the kernel chooses between them by memory alone. In a Guaranteed pod (requests equal to limits) the function processes are chosen first.

The image has no `python3`, so cs-python functions do not run in it as shipped: they fail with error type `RuntimeUnavailable` (`python3 not on PATH`), and the invoker says so at start, at level info. Running them needs an invoker image built with `python3` on its `PATH`; each running cs-python function then adds a Python interpreter, a process of its own, to the memory of the replica, with its scratch directory, which in its namespaces is memory too: the files of its bundle and up to `cs_invoker_pool.limits.python_scratch_mb` of what the function writes (see [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function)). The invoker runs each interpreter in Linux namespaces of its own, which the pod has to allow: see [cs-python and its namespaces](#cs-python-and-its-namespaces).

Every invoker replica runs a consumer for every enabled subscription (internal/roles/invoker/subscriptions.go). With more than one replica, the messages of an `ordered` subscription are therefore taken by more than one consumer; operators who rely on the order of an `ordered` subscription should run a single invoker replica.

### cs-python and its namespaces

With `cs_invoker_pool.isolation.python: namespaces`, the default, the invoker runs each cs-python interpreter in user, mount, PID, network, IPC and UTS namespaces of its own and mounts its view of the system in them (see [Security](Operators-Security#the-runtimes)). The node and the pod must let an unprivileged process do that:

- **The kernel** has user namespaces (`user.max_user_namespaces` above 0, as it is on current distributions). Nodes whose AppArmor lets only the programs its profiles name create user namespaces, as Ubuntu 24.04 does (`kernel.apparmor_restrict_unprivileged_userns=1`), need that sysctl at 0, or a profile of the invoker's own that allows them (below).
- **seccomp.** The pod's seccomp profile must allow `clone` and `unshare` with the namespace flags, and `mount`, `umount2` and `pivot_root`. Kubernetes runs a container without a seccomp profile unless the pod, or the kubelet's `seccompDefault`, asks for `RuntimeDefault`; whether the runtime's default profile allows these calls depends on the runtime and its version (Docker's does).
- **AppArmor.** On nodes that run AppArmor, the container runtime confines every container with its default profile (`cri-containerd.apparmor.d` or `docker-default`), which refuses `mount`. This is the usual reason cs-python is not isolated on Kubernetes.

The invoker tries this once as it starts, with an interpreter that runs nothing, and says what it found. Where the namespaces are refused it logs one error, at level `error`, that begins `cs-python: the interpreters cannot be isolated on this invoker` and says what was refused (under AppArmor's default profile, `making the mounts private: permission denied`) and what to change; its `/readyz` ends with a line that begins `cs-python: isolation unavailable`; and `cs_python_isolation_available` is 0. The pod stays Ready, because its cs-js and cs-wasm functions run, while its cs-python functions fail with `IsolationUnavailable` until the pod is changed and restarted. Where they are allowed, `/readyz` ends with `cs-python: isolated in Linux namespaces` and the gauge is 1. To check a pod (the image has no shell or `curl`):

```sh
kubectl -n code-sous-system logs deploy/cs-invoker-pool | grep cs-python
kubectl -n code-sous-system port-forward deploy/cs-invoker-pool 8082:8082 &
curl -s http://127.0.0.1:8082/readyz
```

The chart's `appArmorProfile.invokerPool`, empty by default, gives the invoker's container another AppArmor profile; the other Deployments keep the runtime's:

| Value | Effect |
| --- | --- |
| `""` | The runtime's default profile, which refuses the mounts. |
| `Unconfined` | No AppArmor confinement for the invoker's container. The namespaces, the process of each function, its limits and the checks of the host still apply, but AppArmor no longer confines the container where functions run. The Pod Security Standards `baseline` and `restricted` refuse it. |
| `Localhost/<name>` | A profile of your own, loaded on every node that may run the invoker, typically the runtime's default with the rules for `mount`, `umount`, `pivot_root` and, where the node restricts them, `userns` added. `baseline` and `restricted` accept it. |
| `RuntimeDefault` | The runtime's default profile, named. |

On Kubernetes 1.30 and later the chart sets the container's `securityContext.appArmorProfile`; on earlier versions it sets the pod annotation `container.apparmor.security.beta.kubernetes.io/cs-invoker-pool`, which those versions read. `helm install` and `helm upgrade` take the version from the cluster; `helm template` takes it from `--kube-version`. A value other than these fails the render.

```sh
helm upgrade --install code-sous deploy/helm/code-sous --set appArmorProfile.invokerPool=Unconfined
```

`Unconfined` and the profiles above were not run on a cluster: the start check and the error were tested in Docker containers whose seccomp profile refuses `mount` the way AppArmor's default profile does, and the chart was rendered for Kubernetes 1.28 to 1.32. An installation that runs only code it trusts can set `cs_invoker_pool.isolation.python: none` instead and leave the profiles as they are; the invoker then warns at start, and warns that every interpreter runs as root when the container runs as root, which the shipped image (`nonroot`) does not.

### Schedules: no Deployment

There is no `cs-scheduler` Deployment, and nothing listens on port 8083. codeQ's own cron produces the ticks of schedules on the topic `cs.schedule`; `cs-control` registers one rule per schedule and reconciles the rules once a minute, and `cs-invoker-pool` takes the ticks from the queue and runs the functions. The settings under `cs_scheduler` are ignored; a config that still has them loads.

Two things follow for the operator. The installation's codeQ API key needs the scope `codeq:schedules:manage` (see [Secrets](#secrets)). And an installation that had the scheduler removes its Deployment when it upgrades; the steps are in [Migrations](Operators-Migrations).

### cs-cadence-poller

The chart leaves the poller out by default (`.Values.replicas.cadencePoller: 0`) and gives no Cadence address, so an installation without Cadence needs nothing. An installation with Cadence sets both: `.Values.replicas.cadencePoller` (2 is a good start) and `.Values.config.cs_cadence_poller.cadence.addr`, the frontend's gRPC API (for example `cadence-frontend:7833`), which the invoker replicas also read to record heartbeats. It also gives each tenant that binds workers its Cadence domains in `cs_cadence_poller.tenant_domains` of `.Values.config`, for example `acme: [orders, billing]`: a tenant left out binds no domain, and a binding of a domain its tenant does not own is not polled (see [Domains](Event-Sources-Cadence-Activities#domains)). The poller scales N per binding. Its port is 8084: `.Values.service.cadencePoller` names it for the Service and the probes of the Deployment, and `cs_cadence_poller.http.addr` in `.Values.config` is where the poller listens, so an installation that changes one changes both.

Sizing the poller is per-binding rather than per-cluster. Each binding declares `pollers.activity` (the number of long-poll goroutines per replica) and `limits.max_inflight_tasks` (the in-flight cap per binding). Across N replicas, the effective concurrency is `replicas * pollers.activity` for long-polls and `replicas * max_inflight_tasks` for in-flight work. Operators with many bindings should plan accordingly; the poller's goroutine count grows linearly with both binding count and per-binding poller count.

Resource sizing for an activity-kind poller is light: 250m CPU request, 256Mi memory request, 1 CPU limit, 512Mi memory limit. Workflow-kind bindings (E8.01) execute workflow code inline on the decision loop and benefit from more CPU headroom; operators running workflow-heavy fleets should size for 1 CPU request and 4 CPU limit per replica.

The poller has no HPA in the chart. Cadence's long-poll model makes CPU a poor autoscaling signal; operators typically scale manually based on binding count and observed poll latency.

## Services

Every Deployment is paired with a ClusterIP Service of the same name (deploy/helm/code-sous/templates/deployments.yaml renders the Service inline). The Service exposes the same port the container listens on, making in-cluster traffic addressable by service name (e.g., `cs-control:8080`, `cs-invoker-pool:8082`). The `cs-invoker-pool` Service is the one the other Deployments call to run functions. External traffic to `cs-http-gateway` flows through whatever Ingress or external LoadBalancer the operator wires in front of the `cs-http-gateway` Service; the chart itself does not render an Ingress object.

The Services are typed ClusterIP, which is the right choice for in-cluster traffic. Operators exposing `cs-http-gateway` externally either patch the Service to LoadBalancer or NodePort in their overlay or — more commonly — front the ClusterIP Service with an Ingress controller (nginx, Traefik, GCE, ALB) configured separately. Sous does not ship a default Ingress; the choice of controller and TLS termination strategy is operator-specific.

## ConfigMap and configuration

A single ConfigMap named `cs-config` (deploy/helm/code-sous/templates/configmap.yaml) holds the rendered `config.yaml` for every Deployment. The content of this config is the `.Values.config` block in values.yaml — a YAML document that every process parses at startup. The chart puts the block in the ConfigMap as it is written. Each role reads the keys it cares about (`cs_control`, `cs_http_gateway`, `cs_invoker_pool`, `cs_cadence_poller`), plus the shared `plugins` block that wires authentication, persistence, messaging, audit, and secrets.

The single-config-for-all-roles pattern is intentional. It guarantees that every process reads the same `plugins.persistence.cefasdb.addr` and `table_prefix`, the same Tikti issuer, the same codeQ address and topic names, and the same `cs_invoker_pool.url`. Drift between processes is the most common cause of opaque misconfiguration bugs in distributed platforms; co-locating the config eliminates this class of bug at the source.

Operators wanting per-Deployment overrides can layer them by templating multiple ConfigMaps and mounting them at different paths. The chart in its current form does not support this; a fork or a patch overlay is required.

## Secrets

The chart does not render Kubernetes Secrets, but it requires four. Two hold a Tikti API key of the tenant reserved for the installation, and every Deployment reads them:

| Secret | Named in | Variable | Opens |
| --- | --- | --- | --- |
| `cs-cefasdb`, key `credential` | `.Values.cefasdbCredentialSecret` | `CS_CEFASDB_CREDENTIAL` | The installation's tables in CefasDB |
| `cs-codeq`, key `credential` | `.Values.codeqCredentialSecret` | `CS_CODEQ_CREDENTIAL` | Creating tasks on the installation's codeQ queues, and its schedules |

The other two are what the consumers of codeQ sign in to Tikti with, and only the invoker's Deployment reads them:

| Secret | Named in | Variable | Holds |
| --- | --- | --- | --- |
| `cs-codeq-worker`, key `account` | `.Values.codeqWorkerAccountSecret` | `CS_CODEQ_WORKER_ACCOUNT` | The account of the installation's consumers, an account of the same tenant, as `address:password` |
| `cs-tikti`, key `api_key` | `.Values.tiktiApiKeySecret` | `CS_TIKTI_API_KEY` | The API key of the Tikti installation, which Tikti asks of every sign-in |

The codeQ key needs the scope `codeq:schedules:manage`, because Sous keeps the schedules of all tenants on the installation's queues; without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE`. A key that has `codeq:admin` instead, as earlier versions of Sous asked for, keeps working, and so does one that still has the worker scopes. A token of the same key is how the Deployments recognize each other on the invoker's internal endpoint, so no further secret is needed for that. codeQ lets a token work on tasks only when it lists their commands, which Tikti writes only into the token of an account that signed in: that is what the account is for, and why the key is not enough. Create the Secrets in the chart's namespace; the pods do not start until they exist:

```bash
kubectl create secret generic cs-cefasdb -n code-sous-system --from-file=credential=./cefasdb.credential
kubectl create secret generic cs-codeq -n code-sous-system --from-file=credential=./codeq.credential
kubectl create secret generic cs-codeq-worker -n code-sous-system --from-file=account=./codeq.worker
kubectl create secret generic cs-tikti -n code-sous-system --from-file=api_key=./tikti.api-key
```

[CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ) explain how to create the keys and the account. Tikti allows an account five sign-ins a minute, and an address of the network as many, so the invoker pods that start in the same minute do not all consume at once: see [What Tikti allows an account](Enabled-Services-codeQ#what-tikti-allows-an-account) before you let the invoker scale by many pods in a step. The remaining sensitive material, such as the Vault token, is injected by the operator through one of:

- **External secret manager**: External Secrets Operator, Sealed Secrets, or HashiCorp Vault Agent sidecar fetches the secret and presents it as a file or environment variable.
- **Static Secret object**: applied out-of-band and mounted as a volume or referenced via `envFrom` in a Deployment patch.

Sous reads the other secrets from the configuration YAML, which is mounted from the `cs-config` ConfigMap. Operators following the External Secrets pattern typically render the config with placeholders and use an init container or a templating sidecar to substitute the real values at boot. A future revision of the chart will support sourcing sensitive fields directly from a Secret reference; the v0.1 surface keeps it simple.

## PodDisruptionBudgets

Every Deployment has a PodDisruptionBudget with `minAvailable: 1`, rendered by deploy/helm/code-sous/templates/pdb.yaml. This protects each of them against simultaneous voluntary disruption (node drain, rolling update, eviction). The `minAvailable: 1` floor is the right default for production: it permits a single replica to be unavailable at a time, which suffices for rolling updates as long as `maxUnavailable` on the Deployment is also 1.

Operators running larger replica counts (e.g., 20 invoker replicas) can raise `minAvailable` to maintain higher availability during drains — for example, `minAvailable: "75%"` keeps at least 15 of 20 invokers available during a node drain. The chart's current default trades availability headroom for simplicity; operator overlays should tune per their reliability budget.

## HorizontalPodAutoscalers

The chart renders two HPAs (deploy/helm/code-sous/templates/hpa.yaml): one for `cs-invoker-pool` and one for `cs-http-gateway`. Both target 70% CPU utilization with the min replicas equal to the configured replica count and max replicas of 50 (invoker) and 30 (gateway). The remaining two Deployments (`cs-control`, `cs-cadence-poller`) have no HPA because their workloads do not benefit from CPU-driven autoscaling — the control plane is low-throughput, and the poller is I/O-bound on long-poll RPC.

Operators wanting custom metrics (refusals, queue lag, request rate, p99 latency) layer them through HPA v2's `external` or `pods` metric types, which requires a metrics adapter wired into the cluster (Prometheus Adapter, KEDA, or a cloud-provider equivalent). The chart's HPAs are a starting point; production tuning is operator-specific.

## NetworkPolicy

The chart renders a single NetworkPolicy (deploy/helm/code-sous/templates/networkpolicy.yaml) named `code-sous-default` with empty ingress and egress rules. In Kubernetes semantics, an empty rule (`- {}`) permits all traffic in that direction — so the chart's default is permissive by intent. This default keeps the chart self-contained for clusters without a NetworkPolicy provider; operators with Calico, Cilium, or equivalent should replace this template with tenant-appropriate restrictions.

A production-grade NetworkPolicy for Sous should:

- Allow ingress to `cs-http-gateway` from the Ingress controller's namespace only.
- Deny ingress to `cs-control`, `cs-cadence-poller`, and `cs-invoker-pool` from outside the platform namespace.
- Allow ingress to `cs-invoker-pool` on port 8082 from `cs-control`, `cs-http-gateway` and `cs-cadence-poller`, which send it the invocations whose callers wait.
- Allow egress from every Deployment to CefasDB's gRPC port and to codeQ: to its HTTP API, to its producer stream where `plugins.messaging.codeq.producer_stream_addr` names it, and from `cs-invoker-pool` to its worker stream where `worker_stream_addr` does.
- Allow egress from every Deployment to Tikti, which issues the access tokens for CefasDB and codeQ and the tokens the Deployments show each other, and where the consumers of `cs-invoker-pool` sign in. `cs-control`, `cs-http-gateway` and `cs-invoker-pool` also fetch its signing keys, to verify the tokens they are shown.
- Allow egress from `cs-invoker-pool` to Vault. It reads the functions' secrets and the tenants' codeQ credentials from it, their keys and the accounts of their consumers.
- Allow egress from `cs-cadence-poller` to the Cadence frontend.

The chart's empty NetworkPolicy is a placeholder; operators with security requirements layer a real policy on top.

## Image pinning and rollout

The image reference is composed at template time as `{repository}/cs-server:{tag}` (see deploy/helm/code-sous/templates/deployments.yaml); every Deployment uses it. The default repository is `ghcr.io/osvaldoandrade/sous`, and the default tag is `latest`. Production deployments must pin to a specific tag (a SemVer release, a commit SHA, or a content-addressable digest) rather than `latest`; `latest` defeats the immutability guarantees of Kubernetes' rolling update and makes rollback fragile.

The Deployment's update strategy defaults to RollingUpdate (Kubernetes default) with `maxSurge: 25%` and `maxUnavailable: 25%`. For `cs-control` with 2 replicas, this rounds to `maxSurge: 1, maxUnavailable: 1`, which permits one replacement pod to start before the old pod terminates. For `cs-invoker-pool` with 10 replicas, the defaults permit 3 unavailable and 3 surge during rollouts. Operators wanting tighter or looser bounds patch the Deployment's `spec.strategy.rollingUpdate` block.

Image pull credentials are injected via `imagePullSecrets` on the Deployment's spec, which the chart does not currently template. Operators using a private registry add a `imagePullSecrets` entry to the Deployments via overlay, or rely on a service account with `imagePullSecrets` attached.

## Probes

Every role serves `/healthz` (liveness) and `/readyz` (readiness) on its own listener. The chart configures both probes via HTTP GET against the container's port. The probes share the same path conventions across roles:

- `/healthz` returns 200 OK if the process is alive. It does not check dependencies.
- `/readyz` returns 200 OK if the process can serve traffic. On the gateway and the invoker that means CefasDB accepts the installation's credential: the calls whose callers wait do not use codeQ, so an outage of codeQ does not take these pods out of their Services. The control plane and the Cadence poller also need codeQ to accept the installation's credential, since they manage the schedules and queue the work that nobody waits for. The check also needs Tikti, which issues the access tokens. The invoker's body ends with a line on how its cs-python interpreters run (`cs-python: isolated in Linux namespaces`, `cs-python: isolation unavailable, ...`, `cs-python: not isolated (...)`), which does not change its readiness: see [cs-python and its namespaces](#cs-python-and-its-namespaces).

Probe timing is left at Kubernetes defaults (initial delay 0, period 10s, timeout 1s, failure threshold 3, success threshold 1 for readiness). Operators tuning for faster failover should reduce the period and failure threshold; operators tuning for slower-starting workloads should increase the initial delay.

When a pod is told to stop, the server stops accepting requests and lets the requests in flight finish for up to `server.shutdown_grace_ms` (10 seconds by default, 30 in the chart's values); its queue consumers take no new messages and finish the one in hand. The invoker then writes, for up to 5 seconds, the activations it holds of functions whose durability is `async`. The chart sets `terminationGracePeriodSeconds` to 40, above that grace and those 5 seconds; raise both together when synchronous functions run longer, since a function's `timeout_ms` may reach 15 minutes. A function taken from the queue that is still running when the pod is killed is delivered again once its lease runs out, and runs again on another replica.

## CefasDB and codeQ provisioning

The chart does not ship CefasDB or codeQ. These are platform dependencies that the operator provisions separately. Recommended approaches:

- **CefasDB**: deploy the release pinned in `hack/stack/versions.env` as a StatefulSet with one replica and a PersistentVolume. It must run with `-fsync`, trust the same Tikti as Sous, and have the TTL reaper on. More replicas are not supported, so its pod's restart time is the time Sous is down; protect the pod from eviction, and back up its data. See [CefasDB](Enabled-Services-CefasDB) for the options, the credential and capacity.
- **codeQ**: deploy the version that `hack/stack/versions.env` names as `CODEQ_REF`, from the [codeQ repository](https://github.com/osvaldoandrade/codeq). It is the version of codeQ's Go clients in `go.mod`, which Sous is built with and tested on (see [codeQ](Enabled-Services-codeQ#setting-up-codeq)). It needs persistent storage and must trust the same Tikti as Sous, for the audience of its producers and for that of its workers. Its gRPC streams are optional: where it opens them, name them in `.Values.config` and expose their ports in its Service. Topics need no provisioning. See [codeQ](Enabled-Services-codeQ) for the settings and credentials.

Both dependencies should live in their own namespace (e.g., `cefasdb-system`, `codeq-system`) and expose Services that the Sous pods reach by DNS. The `.Values.config` block references them by hostname (`cefasdb.default.svc.cluster.local:9090` with TLS, and `codeq.default.svc.cluster.local:80`, in the default values); operators adjust these to match their actual cluster topology.

## Observability

Every pod exposes Prometheus metrics at `/metrics` on its port. The chart does not ship a ServiceMonitor or PodMonitor — operators using the kube-prometheus stack layer those separately, one per Deployment, each targeting that Deployment's one port. A process serves the same set of measurements on every port it listens on, so scraping one port per pod is the rule; in this chart every pod has one role and one port. The metric prefix is `cs_` (e.g., `cs_invocations_total`, `cs_invoker_refused_total`, `cs_invoker_queue_lag_seconds`, `cs_schedule_ticks_total`). [Observability](Operators-Observability) lists the series and their labels.

Structured logs are emitted to stdout in JSON form by every pod. Kubernetes' default log collection (kubectl logs, fluentd/fluent-bit sidecars, cloud-provider log aggregators) captures these without further configuration.

Sous exports distributed traces over OTLP/gRPC when `server.tracing.endpoint` names a receiver, such as an OpenTelemetry Collector in the cluster; the chart sets none, so tracing is off until the configuration names one. See [Tracing](Operators-Observability#tracing). Either way, the gateway copies a request's W3C `traceparent` header into the trigger of the activation, where it can be correlated with the traces of the caller.

## Verifying a deployment

After `helm install` (or `helm upgrade`) succeeds, the operator should verify:

1. All four Deployments report Ready replicas equal to the configured count.
2. All four Services have endpoints (`kubectl get endpoints -n code-sous-system`).
3. `/readyz` returns 200 for every pod (`kubectl exec` or a probe-driven Ready status).
4. `cs-control` responds to a tenant-scoped read (`curl http://cs-control:8080/v1/tenants/{tenant}/...` from inside the cluster, with a valid bearer token).
5. `cs-http-gateway` responds to an invoke request for a published function. A `503 CS_INVOKER_UNAVAILABLE` here means that the gateway cannot reach the invoker at `cs_invoker_pool.url`, or that the invoker refuses its token.
6. A schedule can be created. A `503 CS_CODEQ_UNAVAILABLE` whose message names `codeq:schedules:manage` means that the codeQ key lacks that scope.
7. The invoker pods consume: their logs have no `no tasks can be claimed` that is not followed by `tasks can be claimed again`. The first means that the consumers got no token from Tikti, or no answer from codeQ, and names the reason.
8. `cs_schedule_ticks_total` on an invoker pod grows once the schedule's first slot has passed.
9. On an invoker image with `python3`, `/readyz` of an invoker pod ends with `cs-python: isolated in Linux namespaces`, and `cs_python_isolation_available` is 1 (see [cs-python and its namespaces](#cs-python-and-its-namespaces)).

The fastest end-to-end check is to publish a small function via `cs-control` and invoke it via `cs-http-gateway`; that single test exercises Tikti, CefasDB reads and writes, the call from the gateway to the invoker, and the invoker's full execution path. An invocation with `"mode":"async"` adds the codeQ publish and consume.

## Configuration overlays

The chart in deploy/helm/code-sous accepts a single `--values` override file per `helm install` invocation. For more elaborate environment-specific customization, operators typically maintain one base values file (committed in version control alongside the chart) plus one per-environment overlay (dev, staging, prod). The overlay overrides only the fields that differ: replica counts, image tag, CefasDB address, codeQ base URL, Tikti URL, and any sensitive credential references.

A common pattern is to keep the cluster-level config in the overlay's `.Values.config` block and let the chart render the ConfigMap. Operators with sophisticated config management (Kustomize, ArgoCD with Helm post-renderer) layer additional transformations after Helm renders the chart — for example, substituting secret references into the ConfigMap, adding sidecar containers for secret-fetching, or patching the Deployment for cloud-specific node selectors.

## Image building

The server is produced by `go build ./cmd/cs-server` from the repository root (`make build` writes it to `bin/cs-server`, next to the CLI `bin/cs`). It is a single static binary with no native dependencies, which makes containerization straightforward — the multi-stage Dockerfile at deploy/codecloud-local.Dockerfile builds it and copies it into `gcr.io/distroless/static-debian12:nonroot` as `/app/cs-server`, the image's entrypoint. The image contains nothing else, and it takes no build argument that selects a component: the roles are chosen by the container's arguments. The chart references this one image for every Deployment, as `{repository}/cs-server:{tag}`.

A reproducible build pipeline pins the Go toolchain version, builds with `CGO_ENABLED=0`, and tags the resulting image with the commit SHA. The chart's `.Values.image.tag` should reference this SHA (or a SemVer that maps deterministically to a SHA via a release manifest). All Deployments use the same image and the same tag, which simplifies the rollout story at the cost of forcing all-or-nothing version bumps.

## Storage requirements

The Sous pods themselves are stateless and require no PersistentVolumes. Their state lives in CefasDB (see [CefasDB](Enabled-Services-CefasDB) for capacity, and [Administrative Operations](Operators-Administrative-Operations) for backup and restore) and in codeQ's queues (see [codeQ](Enabled-Services-codeQ) for its storage). The Sous pods can be scheduled on any node and rescheduled freely; pod restarts and node drains lose no stored state as long as CefasDB and codeQ remain available. A caller that waited on a pod that went away gets an error and repeats its call; queued work is delivered again.

The ConfigMap holding `cs-config` is read-only mounted. The security-context flag `readOnlyRootFilesystem: true` works for all Deployments, except that `cs-invoker-pool` needs a writable temporary directory to run cs-python functions, on an image that has `python3`.

## Upgrading

Sous follows SemVer for the appVersion. A patch bump (0.1.0 → 0.1.1) is always backwards compatible: it does not change how records are stored, does not change the codeQ envelope shape, and does not change the REST API. Operators upgrade patch versions by bumping `.Values.image.tag` and running `helm upgrade`. Rolling update completes without service interruption thanks to the PDB of each Deployment.

A minor bump (0.1.0 → 0.2.0) may add new fields to envelopes or new endpoints to the REST API but does not break existing clients. The release notes document any additive change. Upgrade procedure is the same as for patch versions.

A major bump (0.x → 1.0, or 1.x → 2.0) may include breaking changes. Read the release notes carefully, run the migration procedure (if one is documented), and stage the upgrade in non-production before applying to production. The migration may include a change of the stored records, a new version of a codeQ topic, or an API surface change. See [Migrations](Operators-Migrations).

Downgrading from a patch or minor version is generally safe and follows the same procedure with an older tag. Downgrading across a major version is not supported without explicit operator action (e.g., restoring an older backup of CefasDB).

## Tearing down

To tear down a Sous deployment, run `helm uninstall code-sous -n code-sous-system`. This removes all Sous-managed resources (Deployments, Services, ConfigMap, PDBs, HPAs, NetworkPolicy). The Namespace itself is removed only if the chart rendered it; if the operator created the namespace externally, the chart's uninstall leaves the namespace intact.

CefasDB and codeQ are not affected by the chart's uninstall — they are provisioned separately. To fully wipe a Sous deployment including state, the operator must also delete the CefasDB and codeQ volumes. Production teardowns are rare; the more common case is a chart upgrade in place or a `helm uninstall && helm install` cycle preserving the underlying state.
