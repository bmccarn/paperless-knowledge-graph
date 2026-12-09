import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createRequire } from 'node:module';
const require = createRequire(import.meta.url);
const { rejectionDetail } = require('../.test-build/api-detail.js');

const reply = (body, status = 422) => new Response(typeof body === 'string' ? body : JSON.stringify(body), { status });
const item = (loc, msg, input) => ({ type: 'x', loc, msg, input, ctx: { error: 'x' }, url: 'https://errors.pydantic.dev/x' });

test('a 422 validation array shows the field reason, without the submitted input', async () => {
  const text = await rejectionDetail(reply({ detail: [item(['body', 'question'], 'Field required', { question: 'secret value' })] }));
  assert.equal(text, 'question: Field required');
});
test('a multi-field response keeps every reason', async () => {
  const text = await rejectionDetail(reply({ detail: [item(['body', 'mode'], "Input should be 'strict' or 'broad'", 'private'), item(['query', 'limit', 0], 'Input should be a valid integer', 'abc'), item([], 'Bad body')] }));
  assert.equal(text, "mode: Input should be 'strict' or 'broad'; limit.0: Input should be a valid integer; Bad body");
  assert.equal(text.includes('private') || text.includes('abc'), false);
});
test('a UUID rejection drops the echoed character, and a long reason list stays whole', async () => {
  const uuid = { type: 'uuid_parsing', loc: ['body', 'submission_id'], msg: 'Input should be a valid UUID, invalid character: expected an optional prefix of `urn:uuid:` followed by [0-9a-fA-F-], found `x` at 0', input: 'x' };
  assert.equal(await rejectionDetail(reply({ detail: [uuid] })), 'submission_id: Input should be a valid UUID');
  const many = Array.from({ length: 100 }, (_, i) => item(['body', `field${i}`], 'Field required'));
  assert.ok((await rejectionDetail(reply({ detail: many }))).includes('field99: Field required'));
});
test('a string detail is returned as before', async () => {
  assert.equal(await rejectionDetail(reply({ detail: 'retry_of requires submission_id' })), 'retry_of requires submission_id');
});
test('non-JSON bodies, no detail, and entries without a message give an empty detail', async () => {
  for (const body of ['<html>Bad gateway</html>', {}, { detail: { reason: 'attempt_active' } }, { detail: [] }, { detail: [null, 5, { loc: ['body', 'a'] }] }]) {
    assert.equal(await rejectionDetail(reply(body, 502)), '', JSON.stringify(body));
  }
});
test('a long detail is cut at 1200 characters', async () => {
  assert.equal((await rejectionDetail(reply({ detail: 'x'.repeat(2000) }))).length, 1200);
});
