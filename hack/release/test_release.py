"""Tests of the scripts of a release. They reach no network.

    python3 -m unittest hack/release/test_release.py
"""
import base64
import contextlib
import email.message
import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
import urllib.response
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import check_tag  # noqa: E402
import dist_tag  # noqa: E402
import pep440  # noqa: E402
import same_artifact  # noqa: E402
import set_crate_version  # noqa: E402

SDK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "sdk", "function")

OURS, OTHER = b"the package of this run", b"another package"
NPM = "https://registry.npmjs.org/@o%2Fpkg/1.2.3"
TARBALL = "https://registry.npmjs.org/@o/pkg/-/pkg-1.2.3.tgz"
INDEX = "https://index.crates.io/so/us/sous-x"
CRATE = "https://static.crates.io/crates/sous-x/sous-x-1.2.3.crate"
PYPI = "https://pypi.org/pypi/sous-x/1.2.3/json"

build_opener = urllib.request.build_opener


class Registry(urllib.request.HTTPSHandler):
    """Answers from a table: a body, or (status, body, headers), or an error.

    What is not in the table is a 404.
    """

    def __init__(self, answers):
        super().__init__()
        self.answers, self.asked = answers, []

    def https_open(self, req):
        self.asked.append(req.full_url)
        answer = self.answers.get(req.full_url, (404, b"", {}))
        if isinstance(answer, Exception):
            raise answer
        status, body, more = answer if isinstance(answer, tuple) else (200, answer, {})
        headers = email.message.Message()
        for name, value in more.items():
            headers[name] = value
        response = urllib.response.addinfourl(io.BytesIO(body), headers, req.full_url, status)
        response.msg = "answer"
        return response


def npm_answer(archive, **changes):
    dist = {"tarball": TARBALL, "integrity": "sha512-" + base64.b64encode(hashlib.sha512(archive).digest()).decode()}
    return json.dumps({"name": "@o/pkg", "version": "1.2.3", "dist": {**dist, **changes}}).encode()


def index_answer(archive, version="1.2.3", name="sous-x", **changes):
    """A line of the index; a member changed to ... is left out."""
    entry = {"name": name, "vers": version, "cksum": hashlib.sha256(archive).hexdigest(), "yanked": False, **changes}
    return json.dumps({k: v for k, v in entry.items() if v is not ...}).encode() + b"\n"


def pypi_answer(files):
    urls = [{"filename": n, "digests": {"sha256": hashlib.sha256(b).hexdigest()}} for n, b in files.items()]
    return json.dumps({"urls": urls}).encode()


class SameArtifact(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        self.file = os.path.join(self.dir, "package")
        with open(self.file, "wb") as f:
            f.write(OURS)
        no_network = mock.patch("socket.socket.connect", side_effect=AssertionError("a test reached the network"))
        no_network.start()
        self.addCleanup(no_network.stop)

    def run_script(self, answers, *args):
        """The exit status, what is printed, the errors and the URLs asked."""
        registry = Registry(answers)
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(urllib.request, "build_opener", lambda *h: build_opener(*h, registry)):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                status = same_artifact.main(list(args))
        return status, out.getvalue().strip(), err.getvalue(), registry.asked

    def npm(self, answers):
        return self.run_script(answers, "npm", "@o/pkg", "1.2.3", self.file)

    def crate(self, answers, *more):
        return self.run_script(answers, "crate", "sous-x", "1.2.3", self.file, *more)

    def refused(self, result, why):
        status, out, err, _ = result
        self.assertEqual((status, out), (1, ""), err)
        self.assertIn(why, err)

    def test_a_version_not_there_is_to_be_published(self):
        self.assertEqual(self.npm({})[:2], (0, "publish"))
        self.assertEqual(self.crate({})[:2], (0, "publish"))
        self.assertEqual(self.crate({INDEX: index_answer(OTHER, "1.2.2")})[:2], (0, "publish"))

    def test_the_same_bytes_are_skipped(self):
        self.assertEqual(self.npm({NPM: npm_answer(OURS), TARBALL: OURS})[:2], (0, "skip"))
        self.assertEqual(self.crate({INDEX: index_answer(OURS), CRATE: OURS})[:2], (0, "skip"))

    def test_other_bytes_fail(self):
        self.refused(self.npm({NPM: npm_answer(OTHER), TARBALL: OTHER}), "are not those of this run")
        self.refused(self.crate({INDEX: index_answer(OTHER), CRATE: OTHER}), "are not those of this run")

    def test_an_archive_without_the_digest_of_the_registry_fails(self):
        # Even when it is the package of this run.
        self.refused(self.npm({NPM: npm_answer(OTHER), TARBALL: OURS}), "integrity")
        self.refused(self.crate({INDEX: index_answer(OTHER), CRATE: OURS}), "checksum")

    def test_a_listed_version_without_its_archive_fails(self):
        self.refused(self.npm({NPM: npm_answer(OURS)}), "answered 404")
        self.refused(self.crate({INDEX: index_answer(OURS)}), "answered 404")

    def test_an_error_is_not_taken_for_absence(self):
        for answer in (
            (500, b"", {}),
            (429, b"", {}),
            (403, b"", {}),
            (410, b"", {}),
            (204, b"", {}),
            urllib.error.URLError("no route"),
            TimeoutError("timed out"),
            ConnectionResetError("reset"),
        ):
            with self.subTest(answer=answer):
                self.refused(self.npm({NPM: answer}), "cannot tell")
                self.refused(self.crate({INDEX: answer}), "cannot tell")

    def test_an_answer_of_another_shape_fails(self):
        for body in (b"", b"<html>", b"{}", b"[]", b"null", b'{"name": "@o/pkg", "version": "1.2.3"}'):
            with self.subTest(body=body):
                self.refused(self.npm({NPM: body}), "unexpected answer")
        self.refused(self.npm({NPM: npm_answer(OURS).replace(b"1.2.3", b"1.2.4", 1)}), "npm answered")
        self.refused(self.crate({INDEX: b""}), "does not answer with the versions")
        self.refused(self.crate({INDEX: b"<html>"}), "unexpected answer")
        self.refused(self.crate({INDEX: index_answer(OURS, name="sous-y")}), "does not answer with the versions")

    def test_a_yanked_crate_is_not_taken_as_published(self):
        self.assertEqual(self.crate({INDEX: index_answer(OURS, yanked=False), CRATE: OURS})[:2], (0, "skip"))
        yanked = {INDEX: index_answer(OURS, yanked=True), CRATE: OURS}
        self.refused(self.crate(yanked), "is yanked")
        # Waiting does not help: it is there.
        self.refused(self.crate(yanked, "--wait", "60"), "is yanked")
        # That it is another package is said first.
        self.refused(self.crate({INDEX: index_answer(OTHER, yanked=True), CRATE: OTHER}), "are not those of this run")
        for value in (..., None, 0, 1, "", "false", "true", [], {}):
            with self.subTest(yanked=value):
                self.refused(self.crate({INDEX: index_answer(OURS, yanked=value), CRATE: OURS}), "does not say, once")

    def test_another_version_yanked_does_not_count(self):
        for value in (True, False):
            with self.subTest(yanked=value):
                other = index_answer(OTHER, "1.2.2", yanked=value)
                self.assertEqual(self.crate({INDEX: other})[:2], (0, "publish"))
                self.assertEqual(self.crate({INDEX: other + index_answer(OURS), CRATE: OURS})[:2], (0, "skip"))

    def test_a_malformed_index_is_not_an_absent_version(self):
        good = index_answer(OTHER, "1.2.2")
        for line, why in (
            (b"[]\n", "does not answer with the versions"),
            (b"null\n", "does not answer with the versions"),
            (b'"1.2.3"\n', "does not answer with the versions"),
            (index_answer(OURS, name=...), "does not answer with the versions"),
            (index_answer(OURS, name=None), "does not answer with the versions"),
            (index_answer(OURS)[:20], "unexpected answer"),
            *((index_answer(OURS, version), "without a semantic version")
              for version in (..., None, 1, ["1.2.3"])),
        ):
            for body in (good + line, line + good):
                with self.subTest(body=body):
                    self.refused(self.crate({INDEX: body}), why)
        self.refused(self.crate({INDEX: index_answer(OURS) * 2, CRATE: OURS}), "does not say, once")

    # Versions of semver.org, and others, that the index may have beside ours.
    VERSIONS = ("0.0.0", "0.10.0", "1.2.2", "1.2.3-0", "1.2.3-rc.1", "1.2.3-alpha.0.x-y", "1.2.3-01a", "1.2.3--",
                "1.2.4+001", "1.2.5+build.01", "1.2.6+a-b.-", "1.2.4-rc.1+build.5", "1.2.4-0+0", "10.20.30")

    def test_the_versions_of_an_index_may_have_prerelease_and_build(self):
        lines = {v: index_answer(OTHER, v) for v in self.VERSIONS}
        for version, line in lines.items():
            with self.subTest(version=version):
                self.assertEqual(self.crate({INDEX: line})[:2], (0, "publish"))
        every = b"".join(lines.values())
        self.assertEqual(self.crate({INDEX: every})[:2], (0, "publish"))
        self.assertEqual(self.crate({INDEX: every + index_answer(OURS), CRATE: OURS})[:2], (0, "skip"))

    def test_a_version_but_for_the_build_metadata_is_neither_there_nor_absent(self):
        def ask(version, *lines, more=()):
            crate = f"https://static.crates.io/crates/sous-x/sous-x-{version}.crate"
            return self.run_script({INDEX: b"".join(lines), crate: OURS}, "crate", "sous-x", version, self.file, *more)

        for version, other in (("1.2.3", "1.2.4"), ("1.2.3-rc.1", "1.2.3-rc.2")):
            exact, beside = index_answer(OURS, version), index_answer(OTHER, other + "+x")
            # The metadata of another version does not count, and ours is found.
            self.assertEqual(ask(version, beside)[:2], (0, "publish"))
            self.assertEqual(ask(version, beside, exact)[:2], (0, "skip"))
            for build in ("+x", "+001", "+build.5", "+a-b.-"):
                for archive in (OURS, OTHER):
                    for yanked in (False, True):
                        near = index_answer(archive, version + build, yanked=yanked)
                        for lines in ((near,), (beside, near), (near, beside), (near, exact), (exact, near)):
                            with self.subTest(version=version, build=build, yanked=yanked, lines=lines):
                                result = ask(version, *lines)
                                self.refused(result, f"has sous-x {version}{build}, which is {version} but for the build")
                                # It is refused before any crate is downloaded.
                                self.assertEqual(result[3], [INDEX])
                                # A run made again, and the wait after publishing, say the same at once.
                                self.assertEqual(ask(version, *lines), result)
                                self.assertEqual(ask(version, *lines, more=("--wait", "60")), result)
        # A release and its prerelease are two versions, whatever the metadata.
        self.assertEqual(ask("1.2.3", index_answer(OTHER, "1.2.3-rc.1+x"))[:2], (0, "publish"))
        self.assertEqual(ask("1.2.3-rc.1", index_answer(OTHER, "1.2.3+x"))[:2], (0, "publish"))

    def test_one_version_that_is_not_semantic_spoils_the_index(self):
        first, *rest = (index_answer(OTHER, v) for v in self.VERSIONS)
        rest = b"".join(rest)
        for version in (
            "", "1", "1.2", "1.2.3.4", "v1.2.3", " 1.2.3", "1.2.3 ", "1.2.3\n", "01.2.3", "1.02.3", "1.2.03", "-1.2.3",
            "1.2.3-", "1.2.3-01", "1.2.3-rc.01", "1.2.3-a..b", "1.2.3-.a", "1.2.3-a.", "1.2.3-a_b", "1.2.3-\u00e9",
            "1.2.3+", "1.2.3+a..b", "1.2.3+.a", "1.2.3+a.", "1.2.3+a+b", "1.2.3+a_b", "1.2.3-+a", "1.2.3-01+a",
            "1.2.3-a..b+c", "1.2.3-rc.1+", "01.2.3+a", "1.2.3-\u0661", "\u0661.2.3",
        ):
            bad = index_answer(OTHER, version)
            for place, body in (("alone", bad), ("first", bad + first + rest), ("between", first + bad + rest),
                                ("last", first + rest + bad), ("with ours", first + index_answer(OURS) + bad)):
                with self.subTest(version=version, place=place):
                    self.refused(self.crate({INDEX: body, CRATE: OURS}), "without a semantic version")

    def test_an_answer_too_long_or_cut_short_fails(self):
        with mock.patch.object(same_artifact, "MAX_ANSWER", 8):
            self.refused(self.npm({NPM: b"123456789"}), "more than 8 bytes")
        self.refused(self.crate({INDEX: (200, index_answer(OTHER, "1.2.2"), {"Content-Length": "999"})}), "bytes of 999")

    def test_a_redirect_stays_on_the_host(self):
        moved = "https://registry.npmjs.org/moved"
        answers = {NPM: (302, b"", {"Location": moved}), moved: npm_answer(OURS), TARBALL: OURS}
        self.assertEqual(self.npm(answers)[:2], (0, "skip"))
        for to in (
            "https://example.com/x",
            "https://pypi.org/x",
            "http://registry.npmjs.org/x",
            "https://registry.npmjs.org:8443/x",
            "https://registry.npmjs.org@example.com/x",
            "https://registry.npmjs.org.example.com/x",
        ):
            with self.subTest(to=to):
                result = self.npm({NPM: (302, b"", {"Location": to}), to: npm_answer(OURS)})
                self.refused(result, "refusing to ask")
                self.assertEqual(result[3], [NPM])

    def test_a_tarball_on_another_host_is_not_asked(self):
        other = "https://example.com/pkg.tgz"
        result = self.npm({NPM: npm_answer(OURS, tarball=other), other: OURS})
        self.refused(result, "refusing to ask")
        self.assertEqual(result[3], [NPM])

    def test_a_missing_file_fails(self):
        self.refused(self.run_script({}, "npm", "@o/pkg", "1.2.3", self.file + ".none"), "FileNotFoundError")

    def test_waiting_for_a_version(self):
        answers, now = iter(["publish", "publish", "skip"]), [0]
        sleep = lambda s: now.__setitem__(0, now[0] + s)  # noqa: E731
        self.assertEqual(same_artifact.wait_for(lambda: next(answers), 60, lambda: now[0], sleep), "skip")
        with self.assertRaisesRegex(same_artifact.Refused, "after 60 seconds"):
            same_artifact.wait_for(lambda: "publish", 60, lambda: now[0], sleep)
        self.refused(self.crate({INDEX: index_answer(OTHER), CRATE: OTHER}, "--wait", "60"), "are not those of this run")

    def pypi(self, answers, files):
        dist, missing = os.path.join(self.dir, "dist"), os.path.join(self.dir, "missing")
        os.makedirs(dist, exist_ok=True)
        for name, body in files.items():
            with open(os.path.join(dist, name), "wb") as f:
                f.write(body)
        result = self.run_script(answers, "pypi", "sous-x", "1.2.3", dist, missing)
        return result, sorted(os.listdir(missing)) if os.path.isdir(missing) else []

    def test_pypi_publishes_only_what_is_missing(self):
        files = {"x.whl": OURS, "x.tar.gz": OTHER}
        result, missing = self.pypi({PYPI: pypi_answer(files)}, files)
        self.assertEqual((result[:2], missing), ((0, "skip"), []))
        result, missing = self.pypi({PYPI: pypi_answer({"x.whl": OURS})}, files)
        self.assertEqual((result[:2], missing), ((0, "publish"), ["x.tar.gz"]))
        # What an earlier run left there is not published along.
        self.refused(self.pypi({}, files)[0], "is not empty")

    def test_pypi_publishes_all_of_a_version_not_there(self):
        result, missing = self.pypi({}, {"x.whl": OURS, "x.tar.gz": OTHER})
        self.assertEqual((result[:2], missing), ((0, "publish"), ["x.tar.gz", "x.whl"]))

    def test_pypi_fails_and_copies_nothing(self):
        files = {"x.whl": OURS, "x.tar.gz": OTHER}
        for why, answer in {
            "not the same: x.whl": pypi_answer({"x.whl": OTHER}),
            "only in the published one: y.whl": pypi_answer({"y.whl": OURS}),
            "without files": pypi_answer({}),
            "unexpected answer": b"{}",
            "cannot tell": (503, b"", {}),
        }.items():
            with self.subTest(why=why):
                result, missing = self.pypi({PYPI: answer}, files)
                self.refused(result, why)
                self.assertEqual(missing, [])


class DistTag(unittest.TestCase):
    PACKAGE = "https://registry.npmjs.org/@o%2Fpkg"

    def setUp(self):
        no_network = mock.patch("socket.socket.connect", side_effect=AssertionError("a test reached the network"))
        no_network.start()
        self.addCleanup(no_network.stop)

    def run_main(self, main, answers, *args):
        """The exit status, what is printed and the errors."""
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(urllib.request, "build_opener", lambda *h: build_opener(*h, Registry(answers))):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                status = main(list(args))
        return status, out.getvalue().strip(), err.getvalue()

    def ask(self, version, newest, answer):
        return self.run_main(dist_tag.main, {self.PACKAGE: answer}, "@o/pkg", version, newest)

    def package(self, *versions, **tags):
        """The answer of npm; release_1_1 stands for the dist-tag release-1.1."""
        tags = {t.replace("release_", "release-").replace("_", "."): v for t, v in tags.items()}
        versions = {v: {"name": "@o/pkg", "version": v} for v in {*versions, *tags.values()}}
        time = {t: "2026-01-01T00:00:00.000Z" for t in ("created", "modified", *versions)}
        return json.dumps({"name": "@o/pkg", "versions": versions, "dist-tags": tags, "time": time}).encode()

    def changed(self, answer, **changes):
        """The answer with some of its members replaced; dist_tags stands for dist-tags."""
        return json.dumps({**json.loads(answer), **{k.replace("_", "-"): v for k, v in changes.items()}}).encode()

    def refused(self, result, why):
        self.assertEqual(result[:2], (1, ""), result[2])
        self.assertIn(why, result[2])

    def test_the_order_of_versions(self):
        order = ["0.9.10", "0.10.0", "1.0.0-1", "1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-rc.2",
                 "1.0.0-rc.10", "1.0.0", "1.0.1-0", "1.0.10"]
        self.assertEqual(sorted(reversed(order), key=dist_tag.precedence), order)

    def test_releases_in_order(self):
        for version, newest, answer, want in (
            ("1.2.3", "true", self.package(latest="1.2.2"), "latest"),
            ("1.10.0", "true", self.package(latest="1.9.0"), "latest"),
            ("1.1.5", "false", self.package(latest="1.2.0"), "release-1.1"),
            ("1.1.6", "false", self.package(latest="1.2.0", release_1_1="1.1.5"), "release-1.1"),
            ("1.3.0-rc.1", "false", self.package(latest="1.2.0"), "next"),
            ("1.3.0-rc.10", "false", self.package(latest="1.2.0", next="1.3.0-rc.9"), "next"),
        ):
            with self.subTest(version=version):
                self.assertEqual(self.ask(version, newest, answer)[:2], (0, want))

    def test_a_package_npm_does_not_show(self):
        for version, newest, want in (("1.2.3", "true", "latest"), ("1.3.0-rc.1", "false", "next")):
            with self.subTest(version=version):
                self.assertEqual(self.ask(version, newest, (404, b"", {}))[:2], (0, want))
        # It would leave the package with a release and without latest.
        self.refused(self.ask("1.1.5", "false", (404, b"", {})), "is not the newest")

    def test_after_a_first_prerelease(self):
        # Whether npm left the package without latest, or put latest on it.
        rc = "1.2.0-rc.2"
        for state, answer in (("without", self.package("1.2.0-rc.1", next=rc)),
                              ("on it", self.package("1.2.0-rc.1", next=rc, latest="1.2.0-rc.1"))):
            for version, newest, want in (("1.2.0-rc.3", "false", "next"), ("1.2.0", "true", "latest"),
                                          ("1.1.9", "true", "latest")):
                with self.subTest(latest=state, version=version):
                    self.assertEqual(self.ask(version, newest, answer)[:2], (0, want))
            with self.subTest(latest=state):
                self.refused(self.ask("1.2.0-rc.0", "false", answer), "next behind 1.2.0-rc.2")
                self.refused(self.ask("1.2.0-rc.1", "false", answer), "on npm already")
                self.refused(self.ask("1.1.9", "false", answer), "is not the newest")

    def test_latest_on_a_prerelease_of_a_package_with_releases_fails(self):
        for latest in ("1.3.0-rc.1", "1.2.4-rc.1"):
            with self.subTest(latest=latest):
                self.refused(self.ask("1.2.5", "true", self.package("1.2.3", latest=latest)), "though it has releases")

    def test_an_old_release_run_again_leaves_latest(self):
        # It was the newest when its job "version" ran.
        self.assertEqual(self.ask("1.2.3", "true", self.package(latest="1.3.0"))[:2], (0, "release-1.2"))
        # A person moved latest back from 1.3.0, which is still the highest.
        self.assertEqual(self.ask("1.2.9", "true", self.package("1.3.0", latest="1.2.8"))[:2], (0, "release-1.2"))

    def test_an_old_release_run_again_leaves_its_line(self):
        for case, answer in (
            ("the dist-tag is above", self.package(latest="1.3.0", release_1_2="1.2.4")),
            # 1.2.4 was published as latest, so the line has no dist-tag yet.
            ("only a version is above", self.package("1.2.4", latest="1.3.0")),
            ("a version is above the dist-tag", self.package("1.2.4", latest="1.3.0", release_1_2="1.2.2")),
        ):
            for newest in ("true", "false"):
                with self.subTest(case=case, newest=newest):
                    self.refused(self.ask("1.2.3", newest, answer), "release-1.2 behind 1.2.4")
        # Another line, or a prerelease of this one, does not count.
        answer = self.package("1.1.9", "1.2.4-rc.1", latest="1.3.0", release_1_1="1.1.9")
        self.assertEqual(self.ask("1.2.3", "false", answer)[:2], (0, "release-1.2"))

    def test_an_old_prerelease_run_again_leaves_next(self):
        for case, answer in (
            ("the dist-tag is above", self.package(latest="1.2.0", next="1.3.0-rc.10")),
            ("only a version is above", self.package("1.3.0-rc.10", latest="1.2.0")),
            ("a version is above the dist-tag", self.package("1.3.0-rc.10", latest="1.2.0", next="1.3.0-rc.1")),
        ):
            with self.subTest(case=case):
                self.refused(self.ask("1.3.0-rc.2", "false", answer), "next behind 1.3.0-rc.10")
        # Somebody put next on a release.
        self.refused(self.ask("1.3.0-rc.2", "false", self.package(latest="1.2.0", next="1.3.0")), "next behind 1.3.0")

    def test_the_same_package_run_again_publishes_nothing(self):
        answers = {NPM: npm_answer(OURS), TARBALL: OURS, self.PACKAGE: self.package("1.2.3", latest="1.3.0")}
        with tempfile.NamedTemporaryFile() as file:
            file.write(OURS)
            file.flush()
            same = self.run_main(same_artifact.main, answers, "npm", "@o/pkg", "1.2.3", file.name)
        self.assertEqual(same[:2], (0, "skip"))
        # The workflow then does not ask for a dist-tag; asked, there is none.
        self.refused(self.run_main(dist_tag.main, answers, "@o/pkg", "1.2.3", "true"), "on npm already")

    def test_a_version_on_npm_has_no_dist_tag(self):
        self.refused(self.ask("1.2.3", "true", self.package(latest="1.2.3")), "on npm already")
        self.refused(self.ask("1.2.3", "true", self.package("1.2.3", latest="1.2.2")), "on npm already")

    def test_another_package_without_latest_fails(self):
        rc = self.package(next="1.2.0-rc.1")
        time = json.loads(rc)["time"]
        for case, answer, why in (
            ("no dist-tag", self.package("1.2.0-rc.1"), "not with next alone"),
            ("no version", self.package(), "not with next alone"),
            ("another dist-tag", self.package(next="1.2.0-rc.1", beta="1.2.0-beta.1"), "not with next alone"),
            ("next not on the highest", self.package("1.2.0-rc.2", next="1.2.0-rc.1"), "not with next alone"),
            ("a release above next", self.package("1.2.0", next="1.2.0-rc.1"), "not with next alone"),
            ("a release below next", self.package("1.1.0", next="1.2.0-rc.1"), "though it had a release"),
            ("next on a release", self.package(next="1.1.0"), "though it had a release"),
            ("a release removed", self.changed(rc, time={**time, "1.1.0": "2026-01-01T00:00:00.000Z"}),
             "though it had a release"),
            ("no times", self.changed(rc, time=None), "does not say when"),
            ("times as a list", self.changed(rc, time=["1.2.0-rc.1"]), "does not say when"),
            ("times without the version", self.changed(rc, time={"created": "", "modified": ""}), "does not say when"),
            ("a version that cannot be compared", self.package("1.2.0-01", next="1.2.0-rc.1"), "not a semantic version"),
        ):
            for version, newest in (("1.3.0", "true"), ("1.3.0-rc.1", "false")):
                with self.subTest(case=case, version=version):
                    self.refused(self.ask(version, newest, answer), why)

    def test_malformed_versions_and_dist_tags_fail(self):
        good = self.package(latest="1.2.2")
        self.assertEqual(self.ask("1.2.3", "true", good)[:2], (0, "latest"))
        for versions in ("1.2.2", ["1.2.2"], [["1.2.2", {}]], None, 1, True):
            with self.subTest(versions=versions):
                self.refused(self.ask("1.2.3", "true", self.changed(good, versions=versions)), "are not objects")
        for tags in ("latest", [["latest", "1.2.2"]], ["latest"], [], None, 1):
            with self.subTest(tags=tags):
                self.refused(self.ask("1.2.3", "true", self.changed(good, dist_tags=tags)), "are not objects")
        for value in (None, 1, True, ["1.2.2"], {"version": "1.2.2"}, "", "1.2", "v1.2.2", "1.2.02", "1.2.2+x", "latest"):
            for tag in ("latest", "beta"):
                with self.subTest(tag=tag, value=value):
                    tags = {"latest": "1.2.2", tag: value}
                    self.refused(self.ask("1.2.3", "true", self.changed(good, dist_tags=tags)), "cannot be compared")

    def test_a_dist_tag_on_a_version_that_is_not_there_fails(self):
        good = self.package(latest="1.2.2")
        for tags in ({"latest": "1.2.1"}, {"latest": "1.2.3"}, {"latest": "1.2.2", "beta": "1.2.0-beta.1"}):
            with self.subTest(tags=tags):
                self.refused(self.ask("1.2.3", "true", self.changed(good, dist_tags=tags)), "not among its versions")
        for manifest in (None, "1.2.2", [], {}, {"version": "1.2.1"}, {"version": None}):
            with self.subTest(manifest=manifest):
                answer = self.changed(good, versions={"1.2.2": manifest})
                self.refused(self.ask("1.2.3", "true", answer), "not among its versions")

    def test_an_answer_that_is_not_the_package_fails(self):
        for status in (204, 401, 403, 410, 429, 500, 503):
            with self.subTest(status=status):
                self.refused(self.ask("1.2.3", "true", (status, b"", {})), "cannot tell")
        for error in (urllib.error.URLError("no route"), TimeoutError("timed out"), ConnectionResetError("reset")):
            with self.subTest(error=error):
                self.refused(self.ask("1.2.3", "true", error), "cannot tell")
        for body in (b"", b"<html>", b"\xff"):
            with self.subTest(body=body):
                self.refused(self.ask("1.2.3", "true", body), "unexpected answer")
        other = self.package(latest="1.2.2").replace(b"@o/pkg", b"@o/other")
        for body in (b"{}", b"[]", b"null", b'"@o/pkg"', other):
            with self.subTest(body=body):
                self.refused(self.ask("1.2.3", "true", body), "did not answer with the package")
        # As npm answers for a package with every version removed.
        gone = json.dumps({"name": "@o/pkg", "time": {"unpublished": {"versions": ["1.2.2"]}}}).encode()
        self.refused(self.ask("1.2.3", "true", gone), "are not objects")

    def test_arguments_that_make_no_sense_fail(self):
        answer = self.package(latest="1.2.2")
        self.refused(self.ask("1.2.3-01", "false", answer), "not a semantic version")
        self.refused(self.ask("1.2.3-rc.1", "true", answer), "cannot be the newest")
        for newest in ("", "True", "yes"):
            with self.subTest(newest=newest):
                self.assertEqual(self.ask("1.2.3", newest, answer)[:2], (2, ""))

    def test_a_race_is_not_seen(self):
        # Two releases ask before either publishes: both get latest, and the
        # last to publish has it. The jobs must not run at the same time.
        before = self.package(latest="1.2.8")
        self.assertEqual(self.ask("1.3.0", "true", before)[1], "latest")
        self.assertEqual(self.ask("1.2.9", "true", before)[1], "latest")
        # One after the other, the older one leaves latest where it is.
        self.assertEqual(self.ask("1.2.9", "true", self.package("1.2.8", latest="1.3.0"))[1], "release-1.2")

    def test_there_is_a_dist_tag_or_an_error(self):
        # The release gives npm publish what is printed: it is never empty.
        states = [{}] + [{self.PACKAGE: answer} for answer in (
            self.package(latest="1.2.0"), self.package("1.1.5", latest="1.2.0", next="1.3.0-rc.1"),
            self.package(next="1.3.0-rc.1"), self.package(latest="1.3.0-rc.1"),
            self.package(latest="1.0.0", release_2_0="2.0.0"), self.package(latest="1.2.0", release_1_1="1.1.5"),
        )]
        found = set()
        for state in states:
            for version in ("0.9.0", "1.1.5", "1.1.6", "1.2.0", "1.2.1", "1.3.0-rc.1", "1.3.0-rc.2", "1.3.0", "2.0.1", "3.0.0"):
                for newest in ("true", "false"):
                    with self.subTest(state=state, version=version, newest=newest):
                        status, out, err = self.run_main(dist_tag.main, state, "@o/pkg", version, newest)
                        if status == 0:
                            want = ("next",) if "-" in version else ("latest", "release-" + version.rpartition(".")[0])
                            self.assertIn(out, want)
                        else:
                            self.assertEqual((status, out), (1, ""))
                            self.assertIn("error: ", err)
                        found.add(out.partition("-")[0])
        self.assertEqual(found, {"", "latest", "next", "release"})

    def check_after(self, version, tag, answer):
        args = ["--after", "@o/pkg", version] + ([tag] if tag else [])
        with mock.patch.object(dist_tag, "WAIT", 0):
            return self.run_main(dist_tag.main, {self.PACKAGE: answer}, *args)

    def test_a_race_is_found_after_publishing(self):
        for tag, ours, other, more in (
            ("latest", "1.2.9", "1.3.0", {}),
            ("next", "1.3.0-rc.2", "1.3.0-rc.10", {"latest": "1.2.0"}),
            ("release-1.1", "1.1.5", "1.1.6", {"latest": "1.2.0"}),
        ):
            key = tag.replace("-", "_").replace(".", "_")
            with self.subTest(tag=tag):
                # Alone, and with the other one after ours: as it must be.
                self.assertEqual(self.check_after(ours, tag, self.package(**more, **{key: ours}))[:2], (0, ""))
                self.assertEqual(self.check_after(ours, tag, self.package(ours, **more, **{key: other}))[:2], (0, ""))
                # Ours after the other one: the dist-tag was taken back.
                lost = self.check_after(ours, tag, self.package(other, **more, **{key: ours}))
                self.refused(lost, f"npm dist-tag add @o/pkg@{other} {tag}")

    def test_after_publishing_an_answer_that_does_not_fit_fails(self):
        self.refused(self.check_after("1.2.3", "latest", self.package(latest="1.2.2")), "after 0 seconds")
        self.refused(self.check_after("1.2.3", "latest", (404, b"", {})), "after 0 seconds")
        self.refused(self.check_after("1.2.3", "latest", (503, b"", {})), "cannot tell")
        self.refused(self.check_after("1.2.3", "latest", self.package("1.2.3", latest="1.2.2")), "is at 1.2.2")
        self.refused(self.check_after("1.1.5", "release-1.1", self.package("1.1.5", latest="1.2.0")), "is at None")
        self.refused(self.check_after("1.2.3", "latest", self.package("1.2.3", latest="1.3.0-rc.1")), "at the prerelease")
        for args in (["1.2.3"], ["@o/pkg", "1.2.3", ""], ["@o/pkg", "1.2.3", "latest", "more"]):
            self.assertEqual(self.run_main(dist_tag.main, {}, "--after", *args)[:2], (2, ""))

    def test_a_version_of_an_earlier_run_keeps_its_dist_tags(self):
        for case, version, answer in (
            ("it is latest", "1.2.3", self.package(latest="1.2.3")),
            # It was latest once, so release-1.2 never was.
            ("latest went on", "1.2.3", self.package("1.2.3", latest="1.3.0")),
            ("its line went on", "1.2.3", self.package("1.2.3", latest="1.3.0", release_1_2="1.2.4")),
            # The tag v3.0.0 was there, and 3.0.0 not on npm.
            ("it never was latest", "2.0.0", self.package(latest="1.0.0", release_2_0="2.0.0")),
            ("another one never was", "1.0.0", self.package(latest="1.0.0", release_2_0="2.0.0")),
            ("its line went on below", "2.0.0", self.package("2.0.0", latest="1.0.0", release_2_0="2.0.1")),
            ("next", "1.3.0-rc.1", self.package(latest="1.2.0", next="1.3.0-rc.1")),
            ("next went on", "1.3.0-rc.1", self.package("1.3.0-rc.1", latest="1.3.0", next="1.3.0-rc.2")),
        ):
            with self.subTest(case=case):
                self.assertEqual(self.check_after(version, None, answer)[:2], (0, ""))

    def test_a_version_of_an_earlier_run_does_not_hide_a_race(self):
        for case, version, answer, why in (
            ("it took latest back", "1.2.3", self.package("1.3.0", latest="1.2.3"), "@o/pkg@1.3.0 latest"),
            ("another one did", "1.2.3", self.package("1.2.3", "1.3.0", latest="1.2.4"), "@o/pkg@1.3.0 latest"),
            ("latest is below it", "1.2.3", self.package("1.2.3", latest="1.2.2"), "latest of @o/pkg is at 1.2.2"),
            ("its line is behind it", "2.0.1", self.package("2.0.1", latest="1.0.0", release_2_0="2.0.0"),
             "@o/pkg@2.0.1 latest"),
            ("only the other one is held", "2.0.0", self.package("3.0.0", latest="1.0.0", release_2_0="2.0.0"),
             "@o/pkg@3.0.0 latest"),
            ("latest is a prerelease", "1.2.3", self.package("1.2.3", latest="1.3.0-rc.1"), "at the prerelease"),
            ("it took its line back", "1.2.3", self.package("1.2.4", latest="1.3.0", release_1_2="1.2.3"),
             "@o/pkg@1.2.4 release-1.2"),
            ("it took next back", "1.3.0-rc.1", self.package("1.3.0-rc.2", latest="1.2.0", next="1.3.0-rc.1"),
             "@o/pkg@1.3.0-rc.2 next"),
            ("next is gone", "1.3.0-rc.1", self.package("1.3.0-rc.1", latest="1.2.0"), "is at None"),
        ):
            with self.subTest(case=case):
                self.refused(self.check_after(version, None, answer), why)


def quietly(main, *args):
    """The exit status of a script and what it says of an error."""
    err = io.StringIO()
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
        return main(list(args)), err.getvalue()


def read(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


class Versions(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name

    def copy(self, *parts):
        """A copy of a file of sdk/function, under the same path."""
        path = os.path.join(self.dir, *parts)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(read(os.path.join(SDK, *parts)))
        return path

    def test_tags_with_a_version_on_pypi(self):
        for tag, want in {
            "v1.2.3": "1.2.3",
            "v0.10.0": "0.10.0",
            "v1.2.3-alpha.1": "1.2.3a1",
            "v1.2.3-beta.2": "1.2.3b2",
            "v1.2.3-rc.0": "1.2.3rc0",
            "v1.2.3-dev.4": "1.2.3.dev4",
        }.items():
            with self.subTest(tag=tag):
                self.assertEqual(pep440.convert(tag), want)

    def test_tags_without_one_are_refused(self):
        for tag in ("v1.2.3-foo", "v1.2.3-rc.1.2", "v1.2.3-rc.01", "v1.2.3-rc", "v1.2.3-rc1", "v1.2.3-post.1",
                    "v1.2.3-", "v01.2.3", "v1.2", "1.2.3", "v1.2.3+x", "v1.2.3\n", ""):
            with self.subTest(tag=tag):
                status, err = quietly(pep440.main, tag)
                self.assertEqual(status, 1)
                self.assertIn(repr(tag), err)
                self.assertIn("use vX.Y.Z", err)
        self.assertIn("post-release", quietly(pep440.main, "v1.2.3-1")[1])

    def test_the_tags_of_a_release(self):
        for tag in ("v0.2.1", "v0.10.0", "v1.2.3", "v1.2.3-0", "v1.2.3-1", "v1.2.3-rc.1", "v1.2.3-rc1", "v1.2.3-alpha",
                    "v1.2.3-foo", "v1.2.3-post.1", "v1.2.3-01a", "v1.2.3-x-y.7.z", "v1.2.3--"):
            with self.subTest(tag=tag):
                self.assertEqual(quietly(check_tag.main, tag), (0, ""))
        for tag in ("", "v", "1.2.3", "vv1.2.3", "V1.2.3", "v1.2", "v1.2.3.4", "v01.2.3", "v1.02.3", "v1.2.03", "v1.2.3-",
                    "v1.2.3-01", "v1.2.3-rc.01", "v1.2.3-a..b", "v1.2.3-.a", "v1.2.3-a.", "v1.2.3-a_b", "v1.2.3+x",
                    "v1.2.3-rc.1+x", "v1.2.3-a/b", "v1.2.3-\u00e9", "v1.2.3\n", " v1.2.3"):
            with self.subTest(tag=tag):
                status, err = quietly(check_tag.main, tag)
                self.assertEqual(status, 1)
                self.assertIn(repr(tag), err)
        self.assertEqual(quietly(check_tag.main)[0], 2)

    def test_the_version_of_the_distribution(self):
        path = self.copy("python", "pyproject.toml")
        before = read(path)
        self.assertEqual(quietly(pep440.main, "v1.2.3-foo", path)[0], 1)
        self.assertEqual(read(path), before)
        self.assertEqual(quietly(pep440.main, "v1.2.3-rc.1", path)[0], 0)
        self.assertEqual(read(path), before.replace('version = "0.0.0"', 'version = "1.2.3rc1"'))

    def test_the_version_of_the_crates(self):
        workspace, crate = self.copy("rust", "Cargo.toml"), self.copy("rust", "sous-function", "Cargo.toml")
        root, before = os.path.dirname(workspace), (read(workspace), read(crate))
        self.assertEqual(quietly(set_crate_version.main, root, "v1.2.3")[0], 1)
        self.assertEqual((read(workspace), read(crate)), before)
        self.assertEqual(quietly(set_crate_version.main, root, "1.2.3-rc.1")[0], 0)
        self.assertEqual(read(workspace), before[0].replace('version = "0.0.0"', 'version = "1.2.3-rc.1"'))
        self.assertEqual(read(crate), before[1].replace('"=0.0.0"', '"=1.2.3-rc.1"'))

    def test_only_semantic_versions_are_written(self):
        for version in ("1.2.3", "0.10.0", "1.2.3-0", "1.2.3-1", "1.2.3-rc.1", "1.2.3-alpha", "1.2.3-x.7.z.92",
                        "1.2.3-01a", "1.2.3-rc-1", "1.2.3--"):
            with self.subTest(version=version):
                workspace, crate = self.copy("rust", "Cargo.toml"), self.copy("rust", "sous-function", "Cargo.toml")
                self.assertEqual(quietly(set_crate_version.main, os.path.dirname(workspace), version)[0], 0)
                self.assertIn(f'\nversion = "{version}"\n', read(workspace))
                self.assertIn(f'version = "={version}"', read(crate))

    def test_other_versions_write_nothing(self):
        for version in ("", "1.2", "v1.2.3", "01.2.3", "1.02.3", "1.2.03", "1.2.3-", "1.2.3-01", "1.2.3-rc.01",
                        "1.2.3-a..b", "1.2.3-.a", "1.2.3-a.", "1.2.3-a_b", "1.2.3+x", "1.2.3-rc.1+x", "1.2.3\n",
                        " 1.2.3", "1.2.3-\u00e9", "1.2.3-\u0661"):
            with self.subTest(version=version):
                workspace, crate = self.copy("rust", "Cargo.toml"), self.copy("rust", "sous-function", "Cargo.toml")
                root, before = os.path.dirname(workspace), (read(workspace), read(crate))
                status, err = quietly(set_crate_version.main, root, version)
                self.assertEqual(status, 1)
                self.assertIn("is not a semantic version", err)
                self.assertEqual((read(workspace), read(crate)), before)

    def test_a_place_missing_or_twice_writes_nothing(self):
        workspace, crate = self.copy("rust", "Cargo.toml"), self.copy("rust", "sous-function", "Cargo.toml")
        root, before, pinned = os.path.dirname(workspace), read(workspace), read(crate)
        for text in (pinned.replace('"=0.0.0"', '"0.0.0"'), pinned + 'sous-function-macros = { version = "=0.0.0" }\n'):
            with open(crate, "w", encoding="utf-8") as f:
                f.write(text)
            self.assertIn("times, not once", quietly(set_crate_version.main, root, "1.2.3")[1])
            self.assertEqual((read(workspace), read(crate)), (before, text))

    MANIFEST = '[package]\nname = "sous-x"\nversion = "0.0.0"\n\n[dependencies]\ndep = "1"\n'
    LOCK = ('version = 4\n\n[[package]]\nname = "dep"\nversion = "1.0.0"\nsource = "registry+x"\nchecksum = "00"\n\n'
            '[[package]]\nname = "sous-x"\nversion = "0.0.0"\ndependencies = [\n "dep",\n]\n')

    def write_package(self, manifest, lock):
        for name, text in (("Cargo.toml", manifest), ("Cargo.lock", lock)):
            with open(os.path.join(self.dir, name), "w", encoding="utf-8", newline="") as f:
                f.write(text)

    def set_package(self, version="1.2.3"):
        """The exit status, the error, and Cargo.toml and Cargo.lock after."""
        status, err = quietly(set_crate_version.main, "--package", self.dir, version)
        return status, err, *(read(os.path.join(self.dir, name)) for name in ("Cargo.toml", "Cargo.lock"))

    def test_the_version_of_the_client_and_nothing_else(self):
        client = os.path.join(SDK, "..", "rust")
        manifest, lock = read(os.path.join(client, "Cargo.toml")), read(os.path.join(client, "Cargo.lock"))
        for version in ("1.2.3", "1.2.3-rc.1"):
            with self.subTest(version=version):
                self.write_package(manifest, lock)
                want = (0, "", manifest.replace('\nversion = "0.0.0"\n', f'\nversion = "{version}"\n'),
                        lock.replace('\nname = "sous-client"\nversion = "0.0.0"\n',
                                     f'\nname = "sous-client"\nversion = "{version}"\n'))
                self.assertEqual(self.set_package(version), want)
                # One line of each file is another one.
                for before, after in ((manifest, want[2]), (lock, want[3])):
                    pairs = list(zip(before.splitlines(), after.splitlines(), strict=True))
                    self.assertEqual([p for p in pairs if p[0] != p[1]], [('version = "0.0.0"', f'version = "{version}"')])
                self.assertEqual(self.set_package(version), want)

    def test_the_order_of_the_manifest_does_not_matter(self):
        other = '[dependencies.dep]\nversion = "0.0.0"\n\n'
        for manifest in (other + '[package]\nversion = "0.0.0"\nname = "sous-x"\n',
                         '[package]\nname = "sous-x"\nrust-version = "0.0.0"\nversion = "0.0.0"\n\n' + other):
            with self.subTest(manifest=manifest):
                self.write_package(manifest, self.LOCK)
                status, err, after, lock = self.set_package()
                self.assertEqual((status, err), (0, ""))
                head, _, rest = manifest.partition("[package]")
                self.assertEqual(after, head + "[package]" + rest.replace('\nversion = "0.0.0"', '\nversion = "1.2.3"', 1))
                self.assertEqual(lock, self.LOCK.replace('"sous-x"\nversion = "0.0.0"', '"sous-x"\nversion = "1.2.3"'))
        # A dependency of the same name, from a registry, is not the crate.
        same = '\n[[package]]\nname = "sous-x"\nversion = "0.0.0"\nsource = "registry+x"\n'
        self.write_package(self.MANIFEST, self.LOCK + same)
        self.assertEqual(self.set_package()[3],
                         self.LOCK.replace('"sous-x"\nversion = "0.0.0"', '"sous-x"\nversion = "1.2.3"') + same)

    def test_an_ambiguous_manifest_or_lock_writes_nothing(self):
        manifest, lock, line = self.MANIFEST, self.LOCK, 'version = "0.0.0"\n'
        ours = lock[lock.rindex("[[package]]"):]
        for case, changed in {
            "no version": (manifest.replace(line, ""), lock),
            "of the workspace": (manifest.replace(line, "version.workspace = true\n"), lock),
            "written in another way": (manifest.replace(line, "version = '0.0.0'\n"), lock),
            "with a comment": (manifest.replace(line, 'version = "0.0.0" # x\n'), lock),
            "twice": (manifest.replace(line, line * 2), lock),
            "two packages": (manifest + "\n" + manifest, lock),
            "in a text before": (manifest.replace(line, 'description = """\n' + line + '"""\n' + line), lock),
            "a package in a text": (manifest + 'x = """\n[package]\n' + line + '"""\n', lock),
            "no package": ('[workspace.package]\n' + line, lock),
            "no name": (manifest.replace('name = "sous-x"\n', ""), lock),
            "not TOML": (manifest + "[", lock),
            "not in the lock": (manifest, lock.replace("sous-x", "sous-y")),
            "in the lock twice": (manifest, lock + "\n" + ours),
            "in the lock with two versions": (manifest, lock + "\n" + ours.replace("0.0.0", "0.0.1")),
            "a dependency in the lock": (manifest, lock.replace(line, line + 'source = "registry+x"\n')),
            "the lock is behind": (manifest.replace("0.0.0", "0.0.1"), lock),
            "the lock is ahead": (manifest, lock.replace("0.0.0", "0.0.1")),
            "the lock has no version": (manifest, lock.replace(line, "")),
            "the lock in another order": (manifest, lock.replace('name = "sous-x"\n' + line, line + 'name = "sous-x"\n')),
            "a lock that is not TOML": (manifest, lock + "<<<<<<<\n"),
            "an empty lock": (manifest, ""),
        }.items():
            with self.subTest(case=case):
                self.assertNotEqual(changed, (manifest, lock))
                self.write_package(*changed)
                status, err, *after = self.set_package()
                self.assertEqual((status, tuple(after)), (1, changed))
                self.assertIn("error: ", err)
        self.write_package(manifest, lock)
        os.remove(os.path.join(self.dir, "Cargo.lock"))
        self.assertEqual(quietly(set_crate_version.main, "--package", self.dir, "1.2.3")[0], 1)
        self.assertEqual(read(os.path.join(self.dir, "Cargo.toml")), manifest)

    def test_a_tag_that_is_no_version_writes_nothing_in_a_package(self):
        self.write_package(self.MANIFEST, self.LOCK)
        for version in ("", "v1.2.3", "1.2.3-01", "1.2.3+x", "1.2.3\n", '1.2.3"\nname = "x', "1.2.3/;d;s/", "1.2.3&", "\\1"):
            with self.subTest(version=version):
                status, err, *after = self.set_package(version)
                self.assertEqual((status, after), (1, [self.MANIFEST, self.LOCK]))
                self.assertIn("is not a semantic version", err)
        self.assertEqual(quietly(set_crate_version.main, "--package", self.dir)[0], 2)


if __name__ == "__main__":
    unittest.main()
