import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeSqlParameters,
  decodeSqlValue,
  encodeSqlValue,
} from '../dist/catalog/sql/codec.js';

test('preserves non-finite SQL doubles and map identity', () => {
  for (const value of [
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ]) {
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

test('bounds decimal scales in both SQL parameter formats', () => {
  assert.equal(
    decodeSqlParameters([{
      kind: 'decimal',
      coefficient: '1',
      scale: 38,
    }])[0].scale,
    38,
  );
  assert.throws(
    () => decodeSqlParameters([{
      kind: 'decimal',
      coefficient: '1',
      scale: 100_000_000,
    }]),
    { status: 400 },
  );
  assert.throws(
    () => decodeSqlValue({ $type: 'decimal', value: '1e-1000' }),
    { status: 400 },
  );
  assert.throws(
    () => encodeSqlValue({
      kind: 'decimal',
      coefficient: 1n,
      scale: 100_000_000,
    }),
    /outside the supported range/u,
  );
});
