#!/usr/bin/env python3
"""Fails for a tag that does not name a version, before a release makes any artifact.

    hack/release/check_tag.py v1.2.3-rc.1

A tag is v and a semantic version without build metadata. The filter of the
workflow lets others through, such as v01.2.3 and v1.2.3-01, which the jobs of
the crates refuse once the binaries and the image are out. Any prerelease is
taken here, also one that PyPI has no version for: that stops the Python
distribution alone (pep440.py).
"""
import sys

from set_crate_version import SEMVER


def main(args):
    if len(args) != 1:
        print("usage: hack/release/check_tag.py <tag>", file=sys.stderr)
        return 2
    tag = args[0]
    if not tag.startswith("v") or not SEMVER.fullmatch(tag[1:]):
        print(f"error: the tag {tag!r} is not v and a semantic version, such as v1.2.3 or v1.2.3-rc.1. Nothing was "
              "released. Delete the tag: without a suffix it would still count when the newest release is looked for",
              file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
