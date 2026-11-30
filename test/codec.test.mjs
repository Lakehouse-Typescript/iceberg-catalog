import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeSqlValue, encodeSqlValue } from '../dist/sql/codec.js';

test('preserves non-finite SQL doubles and map identity', () => {
  for (const value of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
    const encoded = encodeSqlValue(value);
    const decoded = decodeSqlValue(encoded);
    if (Number.isNaN(value)) {
      assert.equal(Number.isNaN(decoded), true);
    } else {
      assert.equal(decoded, value);
    }
  }

  const map = new Map([
    ['one', 1n],
    ['two', Number.NaN],
  ]);
  const encoded = encodeSqlValue(map);
  assert.equal(encoded.$type, 'map');
  const decoded = decodeSqlValue(encoded);
  assert.equal(decoded instanceof Map, true);
  assert.equal(decoded.get('one'), 1n);
  assert.equal(Number.isNaN(decoded.get('two')), true);
});

test('rejects malformed typed SQL parameters', () => {
  assert.throws(
    () => decodeSqlValue({ $type: 'map', entries: [['only one value']] }),
    { status: 400 },
  );
  assert.throws(
    () => decodeSqlValue({ $type: 'double', value: 'not-a-double' }),
    { status: 400 },
  );
});
