# The Cadence API IDL

The `.proto` files under `uber/cadence/api/v1` are the gRPC API of the Cadence
frontend (`uber.cadence.api.v1`), copied unchanged from the official IDL
repository:

- Repository: <https://github.com/cadence-workflow/cadence-idl> (formerly
  `github.com/uber/cadence-idl`, which redirects there)
- Path: `proto/uber/cadence/api/v1`
- Commit: `9d5deb7a629dd79940a1a1e060a0ce12c0b3ee56` (2026-10-19), the IDL
  that the Cadence server release `v1.4.6` is built from (its `idls`
  submodule). The Compose file of the Cadence tests runs that release.

## License

Each `.proto` file carries the MIT notice of Uber Technologies, Inc. in its
header, kept as it came. The repository itself is distributed under the
Apache License 2.0 with a NOTICE that repeats the MIT terms; both are copied
here, as [LICENSE](LICENSE) and [NOTICE](NOTICE).

## Generated code

`make proto` generates the Go code of these files into `internal/cadence/apiv1`
(package `apiv1`). The files keep the `go_package` of the IDL repository; the
Makefile maps them to this module with `protoc`'s `M` options instead of
editing them. To move to another commit, replace the files with those of the
new commit, update the commit above and run `make proto`.
