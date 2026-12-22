'use strict';

// Runs scripts/postinstall.js in a copy of the package, with https.request
// replaced by test/fake-https.js. Run with `npm test` in npm/cs, or with
// `node --test npm/cs/test/postinstall.test.js` from the repository (node 18
// or later).

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const crypto = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const version = '1.2.3';
const goos = { darwin: 'darwin', linux: 'linux', win32: 'windows' }[process.platform];
const goarch = { x64: 'amd64', arm64: 'arm64' }[process.arch];
const ext = goos === 'windows' ? '.exe' : '';
const asset = `cs-${goos}-${goarch}${ext}`;
const release = `https://github.com/osvaldoandrade/sous/releases/download/v${version}`;
const sumsURL = `${release}/SHA256SUMS.txt`;
const binURL = `${release}/${asset}`;
const binary = '#!/bin/sh\necho cs\n';
const binarySHA = crypto.createHash('sha256').update(binary).digest('hex');
const token = 'tok_secret';

const ok = (body) => ({ status: 200, body });
const notFound = { status: 404, body: 'Not Found' };
const redirect = (location) => ({ status: 302, headers: { location } });

// install runs the postinstall script against the answers of scenario and
// returns its exit status, what it wrote, the binary it installed (or null)
// and the requests it made.
function install(t, scenario) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cs-postinstall-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  fs.mkdirSync(path.join(dir, 'scripts'));
  const script = path.join(dir, 'scripts', 'postinstall.js');
  fs.copyFileSync(path.join(__dirname, '..', 'scripts', 'postinstall.js'), script);
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name: '@osvaldoandrade/cs', version }));
  const log = path.join(dir, 'requests.log');
  fs.writeFileSync(log, '');
  const run = spawnSync(process.execPath, ['-r', path.join(__dirname, 'fake-https.js'), script], {
    cwd: dir,
    encoding: 'utf8',
    env: {
      PATH: process.env.PATH,
      GITHUB_TOKEN: token,
      SOUS_TEST_SCENARIO: JSON.stringify(scenario),
      SOUS_TEST_LOG: log,
    },
  });
  const installed = path.join(dir, 'bin', `cs-bin${ext}`);
  return {
    status: run.status,
    output: `${run.stdout}${run.stderr}`,
    binary: fs.existsSync(installed) ? fs.readFileSync(installed, 'utf8') : null,
    requests: fs.readFileSync(log, 'utf8').split('\n').filter(Boolean).map((line) => JSON.parse(line)),
  };
}

test('installs the binary when the checksum file lists it with its sha256', (t) => {
  const got = install(t, {
    [sumsURL]: ok(`${binarySHA}  ${asset}\n${'0'.repeat(64)}  cs-other\n`),
    [binURL]: ok(binary),
  });
  assert.equal(got.status, 0, got.output);
  assert.equal(got.binary, binary);
});

test('accepts the dist/ prefix of the names in the checksum file', (t) => {
  const got = install(t, { [sumsURL]: ok(`${binarySHA}  dist/${asset}\n`), [binURL]: ok(binary) });
  assert.equal(got.status, 0, got.output);
  assert.equal(got.binary, binary);
});

test('does not install a binary whose sha256 differs from the checksum file', (t) => {
  const got = install(t, { [sumsURL]: ok(`${'0'.repeat(64)}  ${asset}\n`), [binURL]: ok(binary) });
  assert.notEqual(got.status, 0, got.output);
  assert.equal(got.binary, null);
  assert.match(got.output, /sha256 mismatch/);
});

test('does not install without the checksum file', (t) => {
  const got = install(t, { [sumsURL]: notFound, [binURL]: ok(binary) });
  assert.notEqual(got.status, 0, got.output);
  assert.equal(got.binary, null, 'the binary was installed without its checksum');
  assert.match(got.output, /SHA256SUMS\.txt/);
});

test('does not install when the checksum file cannot be fetched', (t) => {
  const got = install(t, { [binURL]: ok(binary) });
  assert.notEqual(got.status, 0, got.output);
  assert.equal(got.binary, null, 'the binary was installed without its checksum');
});

test('does not install when the checksum file does not list the binary', (t) => {
  const got = install(t, { [sumsURL]: ok(`${binarySHA}  cs-other\n`), [binURL]: ok(binary) });
  assert.notEqual(got.status, 0, got.output);
  assert.equal(got.binary, null, 'the binary was installed without its checksum');
  assert.match(got.output, new RegExp(`no checksum for ${asset}`));
});

test('sends the token to github.com and not to the host a redirect names', (t) => {
  const assets = 'https://objects.githubusercontent.com/release-assets';
  const got = install(t, {
    [sumsURL]: redirect(`${assets}/sums?sig=1`),
    [`${assets}/sums?sig=1`]: ok(`${binarySHA}  ${asset}\n`),
    [binURL]: redirect(`${assets}/bin?sig=2`),
    [`${assets}/bin?sig=2`]: ok(binary),
  });
  assert.equal(got.status, 0, got.output);
  assert.equal(got.binary, binary);
  const sent = got.requests.map((r) => [new URL(r.url).hostname, r.authorization]);
  assert.deepEqual(sent, [
    ['github.com', `token ${token}`],
    ['objects.githubusercontent.com', null],
    ['github.com', `token ${token}`],
    ['objects.githubusercontent.com', null],
  ]);
});

test('follows a redirect to a path of the same host', (t) => {
  const got = install(t, {
    [sumsURL]: ok(`${binarySHA}  ${asset}\n`),
    [binURL]: redirect('/osvaldoandrade/sous/assets/1'),
    'https://github.com/osvaldoandrade/sous/assets/1': ok(binary),
  });
  assert.equal(got.status, 0, got.output);
  assert.equal(got.binary, binary);
});

test('does not follow a redirect to a URL without TLS', (t) => {
  const got = install(t, { [sumsURL]: ok(`${binarySHA}  ${asset}\n`), [binURL]: redirect('http://example.com/cs') });
  assert.notEqual(got.status, 0, got.output);
  assert.equal(got.binary, null);
  assert.ok(got.requests.every((r) => r.url.startsWith('https:')), JSON.stringify(got.requests));
});
