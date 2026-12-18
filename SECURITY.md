# Security Policy

## Supported versions

Only the latest release of Sous receives security fixes. If you run an
older release, upgrade to the latest one to get them. `cs version` and
`cs-server --version` tell which release you run.

## Reporting a vulnerability

Please do not open a public issue or pull request for a security problem.

Report it through GitHub's private vulnerability reporting for this
repository: open the **Security** tab and click **Report a vulnerability**.
The report stays private between you and the maintainers.

Include as much of the following as you can:

- **Affected version or commit**: the release tag or the commit SHA you tested.
- **Component**: a role of `cs-server` (`control`, `gateway`, `invoker`,
  `cadence`), a runtime (`cs-js`, `cs-python`, `cs-wasm`), the `cs` CLI, the
  container image or Helm chart, or the package under `internal/`.
- **Reproduction steps**: the smallest configuration, function bundle and
  sequence of requests that triggers the problem.
- **Impact**: what an attacker can do, and what access or conditions they
  need first.

## What is in scope

Everything in this repository: the server, the CLI, the runtimes, the
container image, the Helm chart and the release files. Problems in Tikti,
CefasDB or codeQ go to those projects; tell us too when they affect Sous.

Read [Security](wiki/Operators-Security.md) first for what Sous does and
does not promise. For example, cs-python is not a sandbox and does not
isolate tenants from each other. A report that shows a promise broken is
always welcome.

## Disclosure

The fix is released first. The details are published afterwards in a GitHub
security advisory for this repository. Please keep the report private until
that advisory is public.

## Verifying a release

Each release lists the SHA-256 checksums of its files in `SHA256SUMS.txt`,
gives an SBOM for each binary, and names the server image by its digest.
GitHub attests where the binaries and the image were built:

```bash
gh attestation verify cs-linux-amd64 --repo osvaldoandrade/sous
```
