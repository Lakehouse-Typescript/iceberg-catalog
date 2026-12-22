import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SqlError } from 'iceberg-sql';
import { sqlErrorMessage } from '../dist/catalog/sql/errors.js';

test('explains writes submitted in query mode across SQL versions', () => {
  const legacy = new SqlError(
    'INVALID_OPERATION', 'Expected one read-only SQL statement',
  );
  assert.equal(sqlErrorMessage(legacy), 'Use mode "execute" for SQL writes');
  const other = new SqlError('INVALID_OPERATION', 'Another failure');
  const message = sqlErrorMessage(other);
  assert.equal(message, 'The SQL operation could not be applied');
});
