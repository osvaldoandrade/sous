# Security Policy

## Supported versions

Only the latest release of `code-sous` receives security fixes. If you run an
older release, upgrade to the latest one to get them.

## Reporting a vulnerability

Please do not open a public issue or pull request for a security problem.

Report it through GitHub's private vulnerability reporting for this
repository: open the **Security** tab and click **Report a vulnerability**.
The report stays private between you and the maintainers.

Include as much of the following as you can:

- **Affected version or commit**: the release tag or the commit SHA you tested.
- **Component**: for example `cs-control`, `cs-http-gateway`,
  `cs-invoker-pool`, `cs-scheduler`, `cs-cadence-poller`, the `cs` CLI, or the
  package under `internal/`.
- **Reproduction steps**: the smallest configuration, function bundle and
  sequence of requests that triggers the problem.
- **Impact**: what an attacker can do, and what access or conditions they
  need first.

## Disclosure

The fix is released first. The details are published afterwards in a GitHub
security advisory for this repository. Please keep the report private until
that advisory is public.
