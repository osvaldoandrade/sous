#!/usr/bin/env bash
# Builds the function that `cs fn init --runtime wasm` writes, against the
# crates of a checkout in place of those of crates.io:
#
#   hack/release/check_wasm_template.sh <cs> <crates>
#
# <cs> is the CLI and <crates> a workspace such as sdk/function/rust. The
# crates must have the version that the CLI asks for: any, for a CLI that is
# not a release, or that of its tag. It shows that the function builds, not
# that crates.io has the crates. It needs the target wasm32-unknown-unknown.
set -euo pipefail

if [[ $# -ne 2 ]]; then
	echo "usage: hack/release/check_wasm_template.sh <cs> <crates>" >&2
	exit 2
fi
cs="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
crates="$(cd "$2" && pwd)"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
"$cs" fn init "$work/greeter" --runtime wasm
cd "$work/greeter"
grep '^sous-function = ' Cargo.toml

CARGO_TARGET_DIR="$work/target" cargo build --release --target wasm32-unknown-unknown \
	--config "patch.crates-io.sous-function.path=\"$crates/sous-function\""

# Cargo only warns about a patch it does not use. A crate from a registry has
# a source in Cargo.lock; one from a path has none.
if ! awk '/^\[\[package\]\]/ { ours = 0 }
	$0 == "name = \"sous-function\"" { ours = 1; found = 1 }
	ours && /^source = / { registry = 1 }
	END { exit !(found && !registry) }' Cargo.lock; then
	echo "error: the function was not built against $crates" >&2
	exit 1
fi

module="$work/target/wasm32-unknown-unknown/release/module.wasm"
if [[ "$(head -c 4 "$module" | od -An -tx1 | tr -d ' \n')" != 0061736d ]]; then
	echo "error: $module is not a WebAssembly module" >&2
	exit 1
fi
echo "the function of $("$cs" version | head -n 1) builds: $(wc -c <"$module" | tr -d ' ') bytes"
