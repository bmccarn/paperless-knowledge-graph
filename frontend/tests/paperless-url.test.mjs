import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createRequire } from 'node:module';
const require = createRequire(import.meta.url);
const { getPaperlessDocUrl } = require('../.test-build/paperless-url.js');

test('a configured base gives the external document URL, with or without a trailing slash', () => {
  assert.equal(getPaperlessDocUrl(7, 'https://paperless.example'), 'https://paperless.example/documents/7/');
  assert.equal(getPaperlessDocUrl(7, 'http://127.0.0.1:8000/'), 'http://127.0.0.1:8000/documents/7/');
  assert.equal(getPaperlessDocUrl(7, '//paperless.example'), '//paperless.example/documents/7/');
});
test('an unresolved or relative base gives no link, never a route of this app', () => {
  for (const base of ['', '/', '//', 'paperless.example', 'localhost:8000']) assert.equal(getPaperlessDocUrl(7, base), null, base);
});
test('a valid source URL is used even without a base; a relative one is not', () => {
  assert.equal(getPaperlessDocUrl(7, '', 'https://p.example/documents/7/details'), 'https://p.example/documents/7/details');
  assert.equal(getPaperlessDocUrl(7, 'https://paperless.example', 'https://p.example/documents/7/details'), 'https://p.example/documents/7/details');
  assert.equal(getPaperlessDocUrl(7, '', '//p.example/documents/7/details'), '//p.example/documents/7/details');
  assert.equal(getPaperlessDocUrl(7, '', '/documents/7'), null);
  assert.equal(getPaperlessDocUrl(7, 'https://paperless.example', ''), 'https://paperless.example/documents/7/');
});
