import assert from 'node:assert/strict';
import test from 'node:test';
import {
  sqlErrorMessage,
  sqlErrorType,
  sqlStatus,
} from '../dist/catalog/sql/errors.js';

test('maps SQL input errors to client statuses', () => {
  for (const sqlCode of [
    'AMBIGUOUS_COLUMN',
    'CARDINALITY_VIOLATION',
    'COLUMN_NOT_FOUND',
    'DIVISION_BY_ZERO',
    'INVALID_ARRAY_INDEX',
    'MISSING_PARAMETER',
  ]) {
    const error = { sqlCode };
    assert.equal(sqlStatus(error), 400, sqlCode);
    assert.equal(sqlErrorType(error), 'BadRequestException', sqlCode);
  }

  const numeric = { sqlCode: 'NUMERIC_OUT_OF_RANGE' };
  assert.equal(sqlStatus(numeric), 422);
  assert.equal(sqlErrorType(numeric), 'UnprocessableEntityException');
  assert.equal(
    sqlErrorMessage({ sqlCode: 'DIVISION_BY_ZERO' }),
    'Division by zero',
  );
});

test('maps missing snapshots to not found', () => {
  const error = { sqlCode: 'SNAPSHOT_NOT_FOUND' };
  assert.equal(sqlStatus(error), 404);
  assert.equal(sqlErrorType(error), 'NoSuchSnapshotException');
  assert.equal(sqlErrorMessage(error), 'Snapshot not found');
});
