#!/usr/bin/env bash
# Builds the distribution sous-function, the stubs of the module cs, and
# checks it as a user gets it:
#
#   hack/release/python_package.sh <dist dir>
#
# The version is the one in sdk/function/python/pyproject.toml. It installs
# its tools in a virtual environment of its own, so it needs the network.
set -euo pipefail

if [[ $# -ne 1 ]]; then
	echo "usage: hack/release/python_package.sh <dist dir>" >&2
	exit 2
fi
mkdir -p "$1"
out="$(cd "$1" && pwd)"
if [[ -n "$(ls -A "$out")" ]]; then
	echo "error: $out is not empty" >&2
	exit 1
fi
cd "$(dirname "$0")/../../sdk/function/python"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
python3 -m venv "$work/tools"
"$work/tools/bin/pip" install --quiet build==1.2.2.post1 twine==6.1.0
# A copy, so that setuptools leaves nothing in the checkout.
cp -R . "$work/source"
"$work/tools/bin/python" -m build --outdir "$out" "$work/source"
"$work/tools/bin/twine" check --strict "$out"/*

# The wheel holds the stubs, and no module cs, which only the runtime has.
"$work/tools/bin/python" - "$out"/*.whl <<'EOF'
import sys, zipfile

names = [n for n in zipfile.ZipFile(sys.argv[1]).namelist() if ".dist-info/" not in n]
if sorted(names) != ["cs-stubs/__init__.pyi", "cs-stubs/py.typed"]:
    sys.exit(f"error: the wheel holds {names}")
EOF

# A type checker finds the stubs in the environment they are installed in:
# it takes the right function and refuses the wrong one.
python3 -m venv "$work/user"
"$work/user/bin/pip" install --quiet mypy==1.15.0 "$out"/*.whl
mkdir "$work/functions"
cd "$work/functions"
cat >right.py <<'EOF'
import cs


def handler(event: object, ctx: cs.Context) -> cs.Response:
    visits: int = cs.kv.incr("visits")
    return {"statusCode": 200, "body": str(visits)}
EOF
cat >wrong.py <<'EOF'
import cs

visits: str = cs.kv.incr("visits")
EOF
"$work/user/bin/mypy" --strict right.py
if "$work/user/bin/mypy" --strict wrong.py >wrong.txt; then
	echo "error: mypy takes a call that the stubs refuse" >&2
	exit 1
fi
grep -q 'Incompatible types in assignment' wrong.txt || {
	cat wrong.txt >&2
	exit 1
}
