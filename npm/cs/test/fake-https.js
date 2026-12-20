'use strict';

// Preloaded with `node -r` in front of scripts/postinstall.js by
// postinstall.test.js, so that the script runs without a network. It replaces
// https.request with a fake that answers from SOUS_TEST_SCENARIO, a JSON
// object from URL to {status, headers, body}, and appends every request to
// the file SOUS_TEST_LOG, one JSON object a line.

const { EventEmitter } = require('events');
const fs = require('fs');
const https = require('https');
const { Readable } = require('stream');

const scenario = JSON.parse(process.env.SOUS_TEST_SCENARIO || '{}');
const logPath = process.env.SOUS_TEST_LOG;

https.request = function fakeRequest(url, options, callback) {
  const target = String(url);
  if (!target.startsWith('https:')) {
    // As the real https.request does.
    const err = new TypeError(`Protocol "${target.split(':')[0]}:" not supported. Expected "https:"`);
    err.code = 'ERR_INVALID_PROTOCOL';
    throw err;
  }
  const headers = (options && options.headers) || {};
  const authorization = headers.Authorization || headers.authorization || null;
  fs.appendFileSync(logPath, `${JSON.stringify({ url: target, authorization })}\n`);

  const req = new EventEmitter();
  req.end = () => {
    setImmediate(() => {
      const answer = scenario[target];
      if (!answer) {
        req.emit('error', new Error(`getaddrinfo ENOTFOUND (no answer for ${target} in the test)`));
        return;
      }
      const res = Readable.from([Buffer.from(answer.body || '')], { objectMode: false });
      res.statusCode = answer.status;
      res.headers = answer.headers || {};
      callback(res);
    });
  };
  req.destroy = () => {};
  return req;
};
