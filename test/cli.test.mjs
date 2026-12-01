import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import test from 'node:test';

test('prints configuration errors without a stack trace', () => {
  const result = spawnSync(process.execPath, ['dist/cli.js'], {
    encoding: 'utf8',
    env: { ...process.env, ICEBERG_BEARER_TOKEN: '' },
    timeout: 5_000,
  });
  assert.equal(result.status, 1);
  assert.equal(result.stdout, '');
  assert.match(result.stderr, /ICEBERG_BEARER_TOKEN must be set/u);
  assert.doesNotMatch(result.stderr, /\n\s+at /u);
});
