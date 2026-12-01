import assert from 'node:assert/strict';
import test from 'node:test';
import { compareKeyParts } from '../dist/shared/key-order.js';

test('orders tuple prefixes before longer tuples with empty parts', () => {
  assert.equal(compareKeyParts(['a'], ['a', '']), -1);
  assert.equal(compareKeyParts(['a', ''], ['a']), 1);
  assert.equal(compareKeyParts(['a', 'b'], ['a', 'b']), 0);
});
