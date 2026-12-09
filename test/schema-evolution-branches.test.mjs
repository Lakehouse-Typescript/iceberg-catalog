import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  assertNoRequiredFieldTightening,
} from '../dist/catalog/rest/schema-evolution.js';

function metadata(fields) {
  return createMetadata('file:///warehouse/table', {
    type: 'struct',
    'schema-id': 0,
    fields,
  }, { formatVersion: 2 });
}

test('rejects making existing top-level and nested fields required', () => {
  const before = metadata([
    { id: 1, name: 'id', required: false, type: 'long' },
    {
      id: 2,
      name: 'payload',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'value', required: false, type: 'string' }],
      },
    },
  ]);
  const afterTopLevel = metadata([
    { id: 1, name: 'id', required: true, type: 'long' },
    {
      id: 2,
      name: 'payload',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'value', required: false, type: 'string' }],
      },
    },
  ]);
  const afterNested = metadata([
    { id: 1, name: 'id', required: false, type: 'long' },
    {
      id: 2,
      name: 'payload',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: 'value', required: true, type: 'string' }],
      },
    },
  ]);

  assert.throws(() => assertNoRequiredFieldTightening(before, afterTopLevel), {
    icebergCode: 'INVALID_ARGUMENT',
    message: /existing field id \(ID 1\) required/u,
  });
  assert.throws(() => assertNoRequiredFieldTightening(before, afterNested), {
    icebergCode: 'INVALID_ARGUMENT',
    message: /existing field value \(ID 3\) required/u,
  });
});

test('allows relaxed, unchanged, and newly added field requirements', () => {
  const before = metadata([
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'note', required: false, type: 'string' },
  ]);
  const after = metadata([
    { id: 1, name: 'id', required: false, type: 'long' },
    { id: 2, name: 'note', required: false, type: 'string' },
    { id: 3, name: 'new_value', required: true, type: 'int' },
  ]);

  assert.doesNotThrow(() => assertNoRequiredFieldTightening(before, after));
});
