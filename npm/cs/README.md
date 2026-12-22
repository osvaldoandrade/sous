# @osvaldoandrade/cs

`cs` is the command-line client for [Sous](https://github.com/osvaldoandrade/sous), a serverless functions runtime.

This package distributes the prebuilt Go binary, which `npm install` downloads from the matching GitHub Release.

## Install

```sh
npm install -g @osvaldoandrade/cs
```

## Upgrade

```sh
npm install -g @osvaldoandrade/cs@latest
```

## Notes

- The postinstall script installs the binary only when the release's `SHA256SUMS.txt` lists it and its sha256 matches; without the checksum file, or without an entry for the platform's binary, the install fails.
- If the repository is private, you may need `GITHUB_TOKEN`/`GH_TOKEN` set so the postinstall binary download can authenticate. The token is sent only to `github.com` and `api.github.com` over HTTPS, not to the host a download redirects to.
- `npm test` in this directory runs the tests of the postinstall script with Node's test runner (Node 18 or later); they need no network.

