#!/usr/bin/env bash
# Builds the files of a release into dist/:
#
#   cs-<os>-<arch>          the CLI, for Linux, macOS and Windows
#   cs-server-<os>-<arch>   the server, for Linux and macOS
#   <binary>.cdx.json       a CycloneDX SBOM of the modules linked into it
#   SHA256SUMS.txt          the checksums of all of the above
#
#   hack/release/build.sh v1.2.3
#
# The release workflow runs it for a tag; running it in a checkout rehearses
# a release. Each binary records the version, the commit and the commit's
# time (cs version, cs-server --version). The binaries do not depend on when
# or where they are built: the same commit gives the same bytes. An SBOM
# also names the build of the tool that wrote it, so it is the same only on
# the same kind of machine. A checkout with changes not committed gets a
# version that ends in +dirty.
set -euo pipefail

version="${1:-}"
if [[ ! "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
	echo "usage: hack/release/build.sh <version>, such as v1.2.3" >&2
	exit 2
fi

cd "$(dirname "$0")/../.."
if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
	echo "the checkout has changes that are not committed: the version is $version+dirty" >&2
	version="$version+dirty"
fi
commit="$(git rev-parse HEAD)"
date="$(TZ=UTC git show -s --format=%cd --date=format-local:%Y-%m-%dT%H:%M:%SZ HEAD)"
out="${DIST_DIR:-dist}"
# The SBOM generator, pinned. Go fetches it like any module.
sbom_tool="github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod@v1.12.0"

rm -rf "$out"
mkdir -p "$out"

pkg=github.com/osvaldoandrade/sous/internal/version
ldflags="-s -w -X $pkg.Version=$version -X $pkg.Commit=$commit -X $pkg.Date=$date"

build() { # <name> <package> <os> <arch>
	local ext=""
	[[ "$3" == windows ]] && ext=".exe"
	echo "build $1 $3/$4"
	CGO_ENABLED=0 GOOS="$3" GOARCH="$4" go build -trimpath -buildvcs=false -ldflags "$ldflags" \
		-o "$out/$1-$3-$4$ext" "$2"
}

for os in linux darwin windows; do
	for arch in amd64 arm64; do
		build cs ./cmd/cs-cli "$os" "$arch"
	done
done
# The server runs functions in processes of their own on Unix; Windows is
# left out of the release.
for os in linux darwin; do
	for arch in amd64 arm64; do
		build cs-server ./cmd/cs-server "$os" "$arch"
	done
done

# The tool is built once, for this machine. It reads the platform of the
# modules from the Go environment, so each binary's own is set for it.
tool_dir="$(mktemp -d)"
trap 'rm -rf "$tool_dir"' EXIT
GOBIN="$tool_dir" go install "$sbom_tool"
for bin in "$out"/cs-*; do
	name="${bin##*/}"
	platform="${name#cs-server-}"
	platform="${platform#cs-}"
	platform="${platform%.exe}"
	GOOS="${platform%-*}" GOARCH="${platform#*-}" "$tool_dir/cyclonedx-gomod" bin -json -std -noserial -notimestamp \
		-version "$version" -output "$bin.cdx.json" "$bin"
done

(
	cd "$out"
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum cs-* >SHA256SUMS.txt
	else
		shasum -a 256 cs-* >SHA256SUMS.txt
	fi
)
echo "release $version of $commit in $out/"
