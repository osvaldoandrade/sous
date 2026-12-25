#!/usr/bin/env python3
"""Prints the npm dist-tag to publish a version under, or fails.

    hack/release/dist_tag.py <name> <version> <newest: true or false>
    hack/release/dist_tag.py --after <name> <version> [<dist-tag>]

<newest> says whether the tag is the newest release of the repository, as the
job "version" of the release found when it ran. npm publish moves a dist-tag
without asking where it is, so an old release run again, or one that ends
after a newer one, could take it back. What npm has now is looked at first:

  a prerelease                                          next
  the newest release, above every release npm has       latest
  any other release                                     release-X.Y

It fails when the version is on npm already (same_artifact.py says before
whether it is the same package, and then nothing is published), when npm has
a higher version of those the dist-tag is for, even if the dist-tag is not
there, and when npm does not answer as expected.
A 404 is taken for a package without versions. It does not show that the name
is free, nor that it is ours.

A package whose first version is a prerelease may be left without latest, or
with latest on that prerelease. Either is accepted only while npm shows no
release of it, and the first release must then be the newest. Any other
package without latest was changed by somebody, and fails.

The answer is of the moment it is given: npm has no way to publish only if a
dist-tag is still where it was. Whoever publishes between this and npm publish
is not seen. --after, run once the version is published, finds a dist-tag that
was left behind that way and fails. It moves nothing: a person does.

Without a dist-tag, --after is for a version that an earlier run published.
npm does not say under which dist-tag that was, nor where a dist-tag was
before. So it checks what npm has now: next for a prerelease; for a release,
latest, and release-X.Y if it is there. A release above latest must be held by
its release-X.Y. A dist-tag somebody moved may pass for one of a release, and
one moved on purpose may fail.
"""
import json
import sys
import urllib.parse

from same_artifact import PUBLISH, SKIP, Refused, fetch, wait_for
from set_crate_version import SEMVER

# How long npm may take to show a version just published, in seconds. It says
# "a few minutes" itself, and took more than two for v0.8.0.
WAIT = 600


def precedence(version):
    """A key that sorts versions as semantic versions are."""
    if not SEMVER.fullmatch(version):
        raise Refused(f"{version!r} is not a semantic version, such as 1.2.3")
    core, _, suffix = version.partition("-")
    # A number comes before a word, and a prerelease before its release.
    words = [(0, int(w), "") if w.isdigit() else (1, 0, w) for w in suffix.split(".")] if suffix else []
    return [int(n) for n in core.split(".")], not suffix, words


def releases(versions):
    """Those of versions that are not prereleases."""
    return {v for v in versions if "-" not in v}


def line(release):
    """The dist-tag of the releases X.Y.*, such as release-1.2."""
    return "release-" + release.rpartition(".")[0]


def highest(tag, versions):
    """The highest of versions that the dist-tag is for, or None."""
    stable = releases(versions)
    if tag == "next":
        channel = set(versions) - stable
    elif tag == "latest":
        channel = stable
    else:
        channel = {v for v in stable if line(v) == tag}
    return max(channel, key=precedence, default=None)


def published(name):
    """The versions and the dist-tags npm has; both empty when it has no package."""
    body = fetch("https://registry.npmjs.org/" + urllib.parse.quote(name, safe="@"))
    if body is None:
        return {}, {}
    answer = json.loads(body)
    if not isinstance(answer, dict) or answer.get("name") != name:
        raise Refused(f"npm did not answer with the package {name}")
    versions, tags = answer.get("versions"), answer.get("dist-tags")
    if not isinstance(versions, dict) or not isinstance(tags, dict):
        raise Refused(f"npm has {name} with versions or dist-tags that are not objects")
    for tag, version in tags.items():
        if not isinstance(version, str) or not SEMVER.fullmatch(version):
            raise Refused(f"npm has the dist-tag {tag} of {name} at {version!r}, which cannot be compared")
        manifest = versions.get(version)
        if not isinstance(manifest, dict) or manifest.get("version") != version:
            raise Refused(f"npm has the dist-tag {tag} of {name} at {version}, which is not among its versions")
    if "latest" not in tags:
        check_only_prereleases(name, versions, tags, answer.get("time"))
    return versions, tags


def check_only_prereleases(name, versions, tags, time):
    """Fails unless a package without latest is as our prereleases leave it."""
    if set(tags) != {"next"} or tags["next"] != max(versions, key=precedence):
        raise Refused(f"npm has {name} without latest, and not with next alone on its highest version")
    # The times also name the versions that were removed.
    if not isinstance(time, dict) or not versions.keys() <= time.keys():
        raise Refused(f"npm has {name} without latest, and does not say when each version was published")
    if releases(v for v in time if SEMVER.fullmatch(v)):
        raise Refused(f"npm has {name} without latest, though it had a release: a person decides")


def choose(version, newest, versions, tags):
    """The dist-tag for version, given what npm has."""
    ours = precedence(version)
    if version in versions:
        raise Refused(f"{version} is on npm already: a rerun leaves its dist-tags as they are")
    latest = tags.get("latest")
    if "-" in version:
        if newest:
            raise Refused(f"{version} is a prerelease, and cannot be the newest release")
        tag = "next"
    elif not releases(versions):
        # Under another dist-tag the package would have a release and no
        # latest. A latest here is a prerelease, which any release replaces.
        if not newest:
            raise Refused(f"{version} would be the first release on npm, and is not the newest: publish that one first")
        return "latest"
    elif newest and "-" in latest:
        raise Refused(f"npm has latest at the prerelease {latest}, though it has releases: a person decides")
    elif newest and ours > precedence(highest("latest", versions)):
        return "latest"
    else:
        tag = line(version)
    for other in (tags.get(tag), highest(tag, versions)):
        if other is not None and ours <= precedence(other):
            raise Refused(f"{version} would leave the dist-tag {tag} behind {other}: a person decides")
    return tag


def after(name, version, tag=None):
    """SKIP once the dist-tags are where they must be, PUBLISH while npm lacks version."""
    versions, tags = published(name)
    if version not in versions:
        return PUBLISH
    if tag is None and "-" in version:
        tag = "next"
    if tag is not None:
        at = tags.get(tag)
        if at is None or precedence(at) < precedence(version):
            raise Refused(f"{version} was published, and the dist-tag {tag} of {name} is at {at}: a person decides")
        check_dist_tag(name, tag, versions, tags)
        return SKIP
    check_dist_tag(name, "latest", versions, tags)
    if line(version) in tags:
        check_dist_tag(name, line(version), versions, tags)
    return SKIP


def held(release, tags):
    """Whether the dist-tag of its line is on release, or ahead of it."""
    return line(release) in tags and precedence(tags[line(release)]) >= precedence(release)


def check_dist_tag(name, tag, versions, tags):
    """Fails when a version that the dist-tag is for was left ahead of it."""
    at, top = tags[tag], highest(tag, versions)
    if tag == "latest":
        if "-" in at:
            raise Refused(f"the dist-tag latest of {name} is at the prerelease {at}, though it has releases: a person decides")
        # A release may be ahead of latest when a newer tag was there and not
        # on npm: it was published under its line. One that its line does not
        # hold was latest.
        top = highest(tag, {v for v in releases(versions) if not held(v, tags)})
    if top is not None and precedence(at) < precedence(top):
        raise Refused(
            f"the dist-tag {tag} of {name} is at {at}, behind {top}: another release was published at the same time, "
            f"or somebody moved it. If {top} is good, a person puts it back: npm dist-tag add {name}@{top} {tag}"
        )


def main(args):
    checking = args[:1] == ["--after"]
    args = args[1:] if checking else args
    if "" in args or not (len(args) in (2, 3) if checking else len(args) == 3 and args[2] in ("true", "false")):
        print("usage: hack/release/dist_tag.py <name> <version> <newest: true or false>", file=sys.stderr)
        print("       hack/release/dist_tag.py --after <name> <version> [<dist-tag>]", file=sys.stderr)
        return 2
    name, version = args[:2]
    try:
        precedence(version)
        if checking:
            wait_for(lambda: after(name, version, *args[2:]), WAIT)
            return 0
        newest = args[2]
        versions, tags = published(name)
        tag = choose(version, newest == "true", versions, tags)
    except Refused as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        print(f"error: {name}: unexpected answer: {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    print(f"{name} {version}: npm has {json.dumps(tags)}, publish as {tag}", file=sys.stderr)
    print(tag)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
