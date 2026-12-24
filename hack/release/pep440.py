#!/usr/bin/env python3
"""Prints the version on PyPI of a release tag.

    hack/release/pep440.py v1.2.3-rc.1            # 1.2.3rc1
    hack/release/pep440.py v1.2.3 pyproject.toml  # and writes it there

The tags of a release are semantic versions, and PyPI takes the versions of
PEP 440. The two do not agree on every suffix: v1.2.3-1 comes before v1.2.3 as
a semantic version, and after it, as a post-release, in PEP 440. So only the
suffixes that mean the same in both are converted; any other one is refused.
"""
import re
import sys

NUMBER = r"(?:0|[1-9][0-9]*)"
TAG = re.compile(rf"v({NUMBER}\.{NUMBER}\.{NUMBER})(?:-(.+))?")
SUFFIX = re.compile(rf"(alpha|beta|rc|dev)\.({NUMBER})")
PEP440 = {"alpha": "a", "beta": "b", "rc": "rc", "dev": ".dev"}
ACCEPTED = "vX.Y.Z, or vX.Y.Z-alpha.N, -beta.N, -rc.N or -dev.N, without leading zeros"


def convert(tag):
    """The PEP 440 version of tag; ValueError when it has none."""
    match = TAG.fullmatch(tag)
    if not match:
        raise ValueError(f"tag {tag!r} is not a version PyPI can take: use {ACCEPTED}")
    release, suffix = match.groups()
    if suffix is None:
        return release
    if re.fullmatch(r"[0-9]+", suffix):
        raise ValueError(
            f"tag {tag!r} is a prerelease of {release}, but PyPI would read it as a "
            f"post-release, newer than {release}: use {ACCEPTED}"
        )
    match = SUFFIX.fullmatch(suffix)
    if not match:
        raise ValueError(f"the suffix {suffix!r} of tag {tag!r} has no single meaning in PEP 440: use {ACCEPTED}")
    kind, number = match.groups()
    return release + PEP440[kind] + number


def write(path, version):
    """Writes version as the one version line of the pyproject.toml at path."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    text, count = re.subn(r'(?m)^version = "[^"\n]*"$', f'version = "{version}"', text)
    if count != 1:
        raise ValueError(f"{path} has {count} version lines, not one")
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def main(args):
    if len(args) not in (1, 2):
        print("usage: hack/release/pep440.py <tag> [<pyproject.toml>]", file=sys.stderr)
        return 2
    try:
        version = convert(args[0])
        if len(args) == 2:
            write(args[1], version)
    except (OSError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(version)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
