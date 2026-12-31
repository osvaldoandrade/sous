# Operators: Resources

The files in the repository that help you run Sous, and the page that explains each one.

| Directory | Use it to |
|---|---|
| [`deploy/helm/code-sous/`](#the-helm-chart) | Install Sous on Kubernetes |
| [`deploy/observability/`](#alerts-and-dashboards) | Load alerts into Prometheus and dashboards into Grafana |
| [`deploy/sous-deploy-template/`](#the-deployment-workflow) | Build Sous from source and deploy it with GitHub Actions |
| [`roadmap/`](#the-roadmap) | Read the design of each feature |

## The Helm chart

`deploy/helm/code-sous/` installs the Sous server. It creates:

- one Deployment and one Service per role: `cs-control`, `cs-http-gateway`, `cs-invoker-pool` and `cs-cadence-poller`. All run the same `cs-server` image. A role with 0 replicas is left out, and `cs-cadence-poller` has 0 by default;
- the ConfigMap `cs-config`, with the YAML configuration from the chart's value `config`;
- a PodDisruptionBudget per Deployment, HorizontalPodAutoscalers for the invoker and the gateway, a NetworkPolicy and the Namespace.

Before you install it:

- Run CefasDB, codeQ and Tikti yourself. They are not part of the chart.
- Create the two Secrets with the credentials for CefasDB and codeQ.
- Set `image.tag` to a release. The default is `latest`.

To change the configuration, set Helm values; do not edit the ConfigMap. [Deployment: Kubernetes](Operators-Deployment-Kubernetes) has the full procedure, and the [Configuration Reference](Operators-Configuration-Reference) lists the settings.

## Alerts and dashboards

`deploy/observability/` has files that you load into the Prometheus and the Grafana you already run:

| File | Content |
|---|---|
| `slo.yaml` | The service level objectives (SLOs): queries, targets, windows, exclusions and burn-rate tiers. Change this file first, then the alerts and dashboards |
| `alerts.rules.yaml` | Prometheus alerts for each SLO, on several windows and burn rates. Load it with `rule_files:` and reload Prometheus |
| `control-plane.json` | Grafana dashboard of the control plane: API rate and latency, publishes and aliases, error budget, schedule ticks by outcome |
| `execution.json` | Grafana dashboard of the invocations: rate, latency and errors per tenant, functions running, queue lag, cold starts, caches, busiest functions |
| `README.md` | How to import the files, configure the scraping and validate changes |

Each alert has the labels `severity`, `slo`, `service`, `tier` and `runbook`, which Alertmanager can route on. The runbook addresses are placeholders under `https://runbooks.example/`: replace them with yours.

After you change a file, check it from the root of the repository:

| Command | Checks |
|---|---|
| `make slo-validate` | That the two YAML files parse and, when `promtool` is installed, that the rules are valid. Needs `python3` with PyYAML |
| `make dashboards-validate` | That each dashboard is valid JSON |

[Observability](Operators-Observability) explains the metrics and the objectives behind these files.

## The deployment workflow

`deploy/sous-deploy-template/` is a template for a repository of your own that builds and deploys Sous from source:

- `workflow-build-deploy.yml` is a GitHub Actions workflow. You start it by hand with a Sous ref and the name of an environment. It builds the binaries, pushes the `cs-server` image and runs `helm upgrade --install` with the chart of that ref.
- `README.md` lists the inputs and the secrets the workflow needs: `REGISTRY_USERNAME`, `REGISTRY_PASSWORD` and `KUBECONFIG_B64`.

To use it, copy the files into your repository. Set the registry in the workflow, and add a file `environments/<environment>/values.yaml` with your Helm values. An upgrade of Sous does not require a change to the template.

## The roadmap

`roadmap/` has one directory per epic, with its goals, acceptance criteria and design notes. It is not a release schedule. The status of each item is in its GitHub issue, not in these files.

| Directory | Subject |
|---|---|
| `roadmap/e1-v01-hardening/` | Reliability of the control plane and of execution |
| `roadmap/e2-dx-cli/` | The CLI and the developer experience |
| `roadmap/e3-runtimes/` | Runtimes besides `cs-js` |
| `roadmap/e4-triggers/` | Triggers besides HTTP |
| `roadmap/e5-packaging/` | Bundles, signatures, SBOMs and import maps |
| `roadmap/e6-security/` | Egress policies, secret providers and audit sinks |
| `roadmap/e7-observability/` | Activation sampling and the tree of calls |
| `roadmap/e8-cadence/` | Cadence |

[Roadmap](Reference-Roadmap) is the summary for operators.

## Next steps

- [Runbooks](Operators-Runbooks): what to do when an alert fires.
- [Capacity and Limits](Operators-Capacity-and-Limits): choose replicas and memory for the chart.
- [Migrations](Operators-Migrations): what to do when you upgrade.
