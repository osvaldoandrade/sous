#!/usr/bin/env python3
"""Says whether a package is still to be published, or fails.

    hack/release/same_artifact.py npm   <name> <version> <file.tgz>
    hack/release/same_artifact.py crate <name> <version> <file.crate> [--wait <seconds>]
    hack/release/same_artifact.py pypi  <name> <version> <dist dir> <missing dir>

A release that failed halfway is run again, and a registry takes a version
once. That the version is there does not show that it is this package: the
tag may have moved, or somebody may have published by hand. So what the
registry has is compared with what this run built:

  not there        prints "publish"
  there, the same  prints "skip"
  there, not the same, or the registry does not answer as expected: fails
  there, and yanked from crates.io: fails, though it is the same
  on crates.io with other build metadata, such as 1.2.3+x for 1.2.3: fails

The answer is of the moment it is given. Somebody may publish the version
between it and ours: the registry then refuses ours, and overwrites nothing,
but what it has is not the package of this run until it is compared again.

The same means the same bytes. npm and crates.io: the archive is downloaded,
held to the digest the registry names, and compared with <file>. PyPI: the
SHA-256 it names of each file is that of the file in <dist dir>; the files it
does not have yet are copied to <missing dir>, which must be empty or absent.

A build that does not give the same bytes twice, such as one made again with
another version of npm, fails here though its files may be the same. That is
on purpose: a person then compares the two, and nothing is published.

--wait asks until crates.io has the version, for as long as that.
"""
import argparse
import base64
import hashlib
import http.client
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from set_crate_version import SEMVER

PUBLISH, SKIP = "publish", "skip"

# The only hosts asked, each over https. A redirect stays on the host.
HOSTS = {"registry.npmjs.org", "index.crates.io", "static.crates.io", "pypi.org"}

# The packages are far smaller: more than this is not one of them.
MAX_ANSWER = 32 << 20

# A version in the index of crates.io: unlike the tags of a release, it may
# have build metadata, whose identifiers may be numbers with leading zeros.
CRATE_VERSION = re.compile(rf"{SEMVER.pattern}(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?")


class Refused(Exception):
    """The package must not be published, nor taken as published."""


def check_url(url, hosts):
    """Fails unless url is https on one of hosts, on the port of https."""
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "https" or parts.netloc.lower() not in hosts:
        raise Refused(f"refusing to ask {url}: not https on {', '.join(sorted(hosts))}")


class SameHost(urllib.request.HTTPRedirectHandler):
    """Follows a redirect only to the host that was asked."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        check_url(newurl, {urllib.parse.urlsplit(req.full_url).netloc.lower()})
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def fetch(url, opener=None):
    """The body at url, or None when the registry answers 404."""
    check_url(url, HOSTS)
    opener = opener or urllib.request.build_opener(SameHost)
    request = urllib.request.Request(url, headers={"User-Agent": "release-artifact-check/1", "Cache-Control": "no-cache"})
    try:
        with opener.open(request, timeout=30) as response:
            if response.status != 200:
                raise Refused(f"{url} answered {response.status}: cannot tell whether the version is published")
            body = response.read(MAX_ANSWER + 1)
            length = response.headers.get("Content-Length")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise Refused(f"{url} answered {e.code}: cannot tell whether the version is published") from e
    except (OSError, http.client.HTTPException) as e:
        raise Refused(f"{url}: {e!r}: cannot tell whether the version is published") from e
    if len(body) > MAX_ANSWER:
        raise Refused(f"{url} answered more than {MAX_ANSWER} bytes")
    # A read of a given size does not complain about a body cut short.
    if length is not None and int(length) != len(body):
        raise Refused(f"{url} answered {len(body)} bytes of {length}")
    return body


def must_fetch(url):
    body = fetch(url)
    if body is None:
        raise Refused(f"{url} answered 404, though the registry lists the version")
    return body


def compare(what, local, published):
    """Fails unless the two archives are the same bytes."""
    ours, theirs = hashlib.sha256(local).hexdigest(), hashlib.sha256(published).hexdigest()
    print(f"{what}: sha256 of this run {ours}, published {theirs}", file=sys.stderr)
    if local != published:
        raise Refused(
            f"{what} is published, and its bytes are not those of this run. Compare the two by hand: "
            "the tag may have moved, or the build may not give the same bytes twice"
        )


def npm(name, version, local):
    base = "https://registry.npmjs.org/"
    body = fetch(f"{base}{urllib.parse.quote(name, safe='@')}/{urllib.parse.quote(version)}")
    if body is None:
        return PUBLISH
    answer = json.loads(body)
    if (answer["name"], answer["version"]) != (name, version):
        raise Refused(f"npm answered {answer['name']} {answer['version']} for {name} {version}")
    dist = answer["dist"]
    check_url(dist["tarball"], {"registry.npmjs.org"})
    published = must_fetch(dist["tarball"])
    integrity = "sha512-" + base64.b64encode(hashlib.sha512(published).digest()).decode()
    if integrity not in dist["integrity"].split():
        raise Refused(f"{name} {version}: the tarball does not have the integrity npm names")
    compare(f"{name} {version}", local, published)
    return SKIP


def index_path(name):
    """The path of a crate in the index of crates.io."""
    name = name.lower()
    if len(name) <= 2:
        return f"{len(name)}/{name}"
    if len(name) == 3:
        return f"3/{name[0]}/{name}"
    return f"{name[:2]}/{name[2:4]}/{name}"


def crate(name, version, local):
    body = fetch("https://index.crates.io/" + index_path(name))
    if body is None:
        return PUBLISH
    entries = [json.loads(line) for line in body.splitlines() if line.strip()]
    # Each line is checked, not ours alone: a version is absent only from an
    # index that can be read whole.
    if not entries or not all(isinstance(e, dict) and e.get("name") == name for e in entries):
        raise Refused(f"the index of crates.io does not answer with the versions of {name}")
    if not all(isinstance(e.get("vers"), str) and CRATE_VERSION.fullmatch(e["vers"]) for e in entries):
        raise Refused(f"the index of crates.io has a line of {name} without a semantic version: cannot tell which are "
                      "published")
    # Whether 1.2.3+x takes the place of 1.2.3 is for crates.io to say, and is
    # not presumed: neither is ours there, nor is it absent.
    ours = [e for e in entries if e["vers"].partition("+")[0] == version.partition("+")[0]]
    others = sorted({e["vers"] for e in ours} - {version})
    if others:
        raise Refused(f"the index of crates.io has {name} {', '.join(others)}, which is {version} but for the build "
                      "metadata: cannot tell whether it is the same version. A person decides")
    if not ours:
        return PUBLISH
    entry = ours[0]
    if len(ours) > 1 or not isinstance(entry.get("yanked"), bool):
        raise Refused(f"the index of crates.io does not say, once, whether {name} {version} is yanked")
    published = must_fetch(f"https://static.crates.io/crates/{name}/{name}-{version}.crate")
    if hashlib.sha256(published).hexdigest() != entry["cksum"]:
        raise Refused(f"{name} {version}: the crate does not have the checksum the index names")
    compare(f"{name} {version}", local, published)
    if entry["yanked"]:
        raise Refused(
            f"{name} {version} is the package of this run, and is yanked: new users do not get it, and the version "
            "cannot be published again. A person decides: cargo yank --undo, or a new version"
        )
    return SKIP


def pypi(name, version, dist, missing):
    local = {}
    for file in sorted(os.listdir(dist)):
        with open(os.path.join(dist, file), "rb") as f:
            local[file] = hashlib.sha256(f.read()).hexdigest()
    if not local:
        raise Refused(f"{dist} has no files")
    if os.path.isdir(missing) and os.listdir(missing):
        raise Refused(f"{missing} is not empty")
    body = fetch(f"https://pypi.org/pypi/{urllib.parse.quote(name)}/{urllib.parse.quote(version)}/json")
    published = {} if body is None else {u["filename"]: u["digests"]["sha256"] for u in json.loads(body)["urls"]}
    if body is not None and not published:
        raise Refused(f"PyPI lists {name} {version} without files: they may have been deleted, and it takes none again")
    differ = [f"  only in the published one: {f}" for f in sorted(published.keys() - local.keys())]
    differ += [f"  not the same: {f}" for f in sorted(published.keys() & local.keys()) if published[f] != local[f]]
    if differ:
        raise Refused(f"{name} {version} is published and is not the package of this run:\n" + "\n".join(differ))
    absent = [f for f in local if f not in published]
    for file in local:
        state = "to publish" if file in absent else "published, the same"
        print(f"{file}: sha256 {local[file]}, {state}", file=sys.stderr)
    if not absent:
        return SKIP
    os.makedirs(missing, exist_ok=True)
    for file in absent:
        shutil.copyfile(os.path.join(dist, file), os.path.join(missing, file))
    return PUBLISH


def wait_for(check, seconds, clock=time.monotonic, sleep=time.sleep):
    """Asks until the version is published, and fails when it is not in time."""
    deadline = clock() + seconds
    while check() == PUBLISH:
        if clock() >= deadline:
            raise Refused(f"the version is not in the registry after {seconds} seconds")
        sleep(5)
    return SKIP


def main(args):
    parser = argparse.ArgumentParser(description="Says whether a package is still to be published, or fails.")
    kinds = parser.add_subparsers(dest="kind", required=True)
    for kind in ("npm", "crate", "pypi"):
        sub = kinds.add_parser(kind)
        sub.add_argument("name")
        sub.add_argument("version")
        sub.add_argument("dist" if kind == "pypi" else "file")
        if kind == "pypi":
            sub.add_argument("missing")
        if kind == "crate":
            sub.add_argument("--wait", type=int, default=0)
    o = parser.parse_args(args)
    try:
        if o.kind == "pypi":
            action = pypi(o.name, o.version, o.dist, o.missing)
        else:
            with open(o.file, "rb") as f:
                local = f.read()
            if o.kind == "npm":
                action = npm(o.name, o.version, local)
            elif o.wait:
                action = wait_for(lambda: crate(o.name, o.version, local), o.wait)
            else:
                action = crate(o.name, o.version, local)
    except Refused as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        print(f"error: {o.name} {o.version}: unexpected answer or file: {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    print(action)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
