#!/usr/bin/env python3
"""Writes the version of a release into the crates.

    hack/release/set_crate_version.py sdk/function/rust 1.2.3-rc.1
    hack/release/set_crate_version.py --package sdk/rust 1.2.3-rc.1

The crates for function authors have it in two places, which must agree: the
workspace's, which both crates take, and the exact version of
sous-function-macros that sous-function depends on. Nothing is written unless
each is there exactly once. Cargo.lock follows with `cargo update --workspace`.

--package is for a crate that is no workspace. It writes [package].version of
Cargo.toml and the version of that crate in Cargo.lock, so that --locked takes
them. Both are read again before they are written: if anything else would
change, a dependency among them, nothing is.
"""
import os
import re
import sys

NUMBER = r"(?:0|[1-9][0-9]*)"
# An identifier of a prerelease: a number without leading zeros, or a word
# with at least one character that is not a digit. None is empty.
IDENTIFIER = rf"(?:{NUMBER}|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
# Without build metadata (+x), which the tags of a release do not have.
SEMVER = re.compile(rf"{NUMBER}\.{NUMBER}\.{NUMBER}(?:-{IDENTIFIER}(?:\.{IDENTIFIER})*)?")
PLACES = (
    ("Cargo.toml", re.compile(r'(?m)^(version = ")[^"\n]*(")$')),
    (
        os.path.join("sous-function", "Cargo.toml"),
        re.compile(r'(?m)^(sous-function-macros = \{ version = "=)[^"\n]*(")'),
    ),
)
# The version in [package], before any other table.
PACKAGE = re.compile(r'(?m)^(\[package\]\n(?:(?!\[|version\b)[^\n]*\n)*version = ")[^"\n]*(")$')


def set_version(root, version):
    if not SEMVER.fullmatch(version):
        raise ValueError(f"{version!r} is not a semantic version, such as 1.2.3")
    written = []
    for name, pattern in PLACES:
        path = os.path.join(root, name)
        with open(path, encoding="utf-8") as f:
            text = f.read()
        text, count = pattern.subn(lambda m: m[1] + version + m[2], text)
        if count != 1:
            raise ValueError(f"{path} names the version {count} times, not once")
        written.append((path, text))
    for path, text in written:
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)


def replace_version(path, pattern, version, entry):
    """The text of path with another version in the table that entry finds, and in no other place."""
    # Python 3.11 has it; the scripts that take SEMVER from here need no such one.
    import tomllib

    with open(path, encoding="utf-8", newline="") as f:
        text = f.read()
    want = tomllib.loads(text)
    table = entry(want)
    if not isinstance(table.get("version"), str):
        raise ValueError(f"{path} does not name the version of the crate")
    was, table["version"] = table["version"], version
    text, count = pattern.subn(lambda m: m[1] + version + m[2], text)
    if count != 1 or tomllib.loads(text) != want:
        raise ValueError(f"{path}: cannot tell the version of the crate from the rest of the file")
    return was, text


def set_package_version(root, version):
    if not SEMVER.fullmatch(version):
        raise ValueError(f"{version!r} is not a semantic version, such as 1.2.3")
    manifest, lock = os.path.join(root, "Cargo.toml"), os.path.join(root, "Cargo.lock")
    names = []

    def package(document):
        table = document.get("package")
        if not isinstance(table, dict) or not isinstance(table.get("name"), str):
            raise ValueError(f"{manifest} does not name a package")
        names.append(table["name"])
        return table

    def locked(document):
        # A dependency has a source; the crate of this folder has none.
        ours = [p for p in document.get("package", []) if p.get("name") == names[0] and "source" not in p]
        if len(ours) != 1:
            raise ValueError(f"{lock} has {names[0]} {len(ours)} times, not once")
        return ours[0]

    was, manifest_text = replace_version(manifest, PACKAGE, version, package)
    in_lock = re.compile(rf'(?m)^(\[\[package\]\]\nname = "{re.escape(names[0])}"\nversion = ")[^"\n]*("\n(?!source = ))')
    was_locked, lock_text = replace_version(lock, in_lock, version, locked)
    if was != was_locked:
        raise ValueError(f"{manifest} is at {was}, and {lock} at {was_locked}")
    for path, text in ((manifest, manifest_text), (lock, lock_text)):
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write(text)


def main(args):
    package = args[:1] == ["--package"]
    args = args[1:] if package else args
    if len(args) != 2:
        print("usage: hack/release/set_crate_version.py [--package] <folder> <version>", file=sys.stderr)
        return 2
    try:
        (set_package_version if package else set_version)(*args)
    except (OSError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
