import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  HttpError, isHttpError,
} from 'iceberg-catalog/errors';

test('isHttpError matches the public class and status', () => {
  const error = new HttpError(404, 'Missing table');
  assert.ok(isHttpError(error));
  assert.ok(isHttpError(error, 404));
  assert.ok(isHttpError(error, -1, 404));
  assert.equal(isHttpError(error, -1), false);
  assert.equal(isHttpError({ status: 404 }), false);
  assert.equal(isHttpError(null), false);
});
