/* eslint-disable no-console */
'use strict';

const crypto = require('crypto');
const fs = require('fs');
const https = require('https');
const path = require('path');

// The hosts that get GITHUB_TOKEN. A release download redirects to a signed
// URL on another host, which needs no token, so the token is not sent there.
const TOKEN_HOSTS = new Set(['github.com', 'api.github.com']);
const MAX_REDIRECTS = 5;

function log(msg) {
  console.log(`[cs] ${msg}`);
}

function fail(msg) {
  console.error(`[cs] error: ${msg}`);
  process.exit(1);
}

function getGoOS() {
  switch (process.platform) {
    case 'darwin':
      return 'darwin';
    case 'linux':
      return 'linux';
    case 'win32':
      return 'windows';
    default:
      return null;
  }
}

function getGoArch() {
  switch (process.arch) {
    case 'x64':
      return 'amd64';
    case 'arm64':
      return 'arm64';
    default:
      return null;
  }
}

// headersFor returns the headers of a request to url, a URL object. The
// token goes to GitHub's own hosts over TLS and nowhere else.
function headersFor(url) {
  const headers = {
    'User-Agent': '@osvaldoandrade/cs postinstall',
    Accept: '*/*',
  };
  const token = process.env.GITHUB_TOKEN || process.env.GH_TOKEN || '';
  if (token && url.protocol === 'https:' && TOKEN_HOSTS.has(url.hostname)) {
    headers.Authorization = `token ${token}`;
  }
  return headers;
}

// request GETs url over TLS and follows redirects, choosing the headers of
// every request for the URL it goes to.
function request(url, redirectsLeft = MAX_REDIRECTS) {
  const target = new URL(url);
  if (target.protocol !== 'https:') {
    return Promise.reject(new Error(`refusing to download ${target.href}: only https URLs are followed`));
  }
  return new Promise((resolve, reject) => {
    const req = https.request(target.href, { headers: headersFor(target) }, (res) => {
      const code = res.statusCode || 0;
      const location = res.headers.location;

      if (code >= 300 && code < 400 && location && redirectsLeft > 0) {
        // GitHub release downloads redirect to a signed URL.
        res.resume();
        let next;
        try {
          next = new URL(location, target);
        } catch {
          reject(new Error(`HTTP ${code} for ${target.href} names an invalid location: ${location}`));
          return;
        }
        resolve(request(next, redirectsLeft - 1));
        return;
      }

      if (code < 200 || code >= 300) {
        let body = '';
        res.setEncoding('utf8');
        res.on('data', (d) => {
          body += d;
        });
        res.on('end', () => {
          reject(new Error(`HTTP ${code} for ${target.href}${body ? `: ${body.slice(0, 200)}` : ''}`));
        });
        return;
      }

      resolve(res);
    });

    req.on('error', reject);
    req.end();
  });
}

async function downloadText(url) {
  const res = await request(url);
  return await new Promise((resolve, reject) => {
    let out = '';
    res.setEncoding('utf8');
    res.on('data', (d) => {
      out += d;
    });
    res.on('end', () => resolve(out));
    res.on('error', reject);
  });
}

function parseExpectedSha256(sumText, assetName) {
  const lines = sumText.split(/\r?\n/);
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
    if (parts.length < 2) continue;
    const sha = parts[0].toLowerCase();
    const file = parts[1].replace(/^\*?dist\//, '').replace(/^\*/, '');
    if (file === assetName && /^[0-9a-f]{64}$/.test(sha)) {
      return sha;
    }
  }
  return null;
}

// downloadFileWithSha256 writes the file at url to outPath only when its
// sha256 is expectedSha256.
async function downloadFileWithSha256(url, outPath, expectedSha256) {
  if (!expectedSha256) {
    throw new Error(`no sha256 to verify ${path.basename(outPath)} against`);
  }
  const res = await request(url);

  await fs.promises.mkdir(path.dirname(outPath), { recursive: true });
  const tmpPath = `${outPath}.tmp`;

  const hash = crypto.createHash('sha256');
  const ws = fs.createWriteStream(tmpPath, { mode: 0o755 });

  try {
    await new Promise((resolve, reject) => {
      res.on('data', (chunk) => hash.update(chunk));
      res.pipe(ws);
      res.on('error', reject);
      ws.on('error', reject);
      ws.on('finish', resolve);
    });
  } catch (e) {
    await fs.promises.rm(tmpPath, { force: true });
    throw e;
  }

  const got = hash.digest('hex').toLowerCase();
  if (got !== expectedSha256) {
    await fs.promises.rm(tmpPath, { force: true });
    throw new Error(`sha256 mismatch for ${path.basename(outPath)}: expected ${expectedSha256}, got ${got}`);
  }

  await fs.promises.rename(tmpPath, outPath);
}

async function main() {
  const goos = getGoOS();
  const goarch = getGoArch();
  if (!goos) fail(`unsupported platform: ${process.platform}`);
  if (!goarch) fail(`unsupported arch: ${process.arch}`);

  const pkgPath = path.join(__dirname, '..', 'package.json');
  // eslint-disable-next-line global-require, import/no-dynamic-require
  const pkg = require(pkgPath);
  const version = pkg.version;

  if (!version || typeof version !== 'string') fail('missing package version');

  const owner = process.env.SOUS_GH_OWNER || 'osvaldoandrade';
  const repo = process.env.SOUS_GH_REPO || 'sous';
  const tag = `v${version}`;

  const ext = goos === 'windows' ? '.exe' : '';
  const assetName = `cs-${goos}-${goarch}${ext}`;
  const base = `https://github.com/${owner}/${repo}/releases/download/${tag}`;
  const checksumUrl = `${base}/SHA256SUMS.txt`;
  const binUrl = `${base}/${assetName}`;

  const outPath = path.join(__dirname, '..', 'bin', `cs-bin${ext}`);
  log(`downloading ${assetName} (${tag})`);

  // The binary is installed only when the checksum file of the release lists
  // it and its sha256 matches.
  let sums;
  try {
    sums = await downloadText(checksumUrl);
  } catch (e) {
    throw new Error(`cannot download ${checksumUrl} (${e.message}); ${assetName} is not installed without its checksum`);
  }
  const expected = parseExpectedSha256(sums, assetName);
  if (!expected) {
    throw new Error(`no checksum for ${assetName} in ${checksumUrl}; it is not installed`);
  }

  await downloadFileWithSha256(binUrl, outPath, expected);

  if (goos !== 'windows') {
    await fs.promises.chmod(outPath, 0o755);
  }

  log(`installed ${path.relative(process.cwd(), outPath)}`);
}

main().catch((e) => fail(e.message));

