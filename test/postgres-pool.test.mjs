import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { Client } from 'pg';
import { createPostgreSQLPool } from '../dist/catalog/cli-runtime.js';

const connectionString = process.env.ICEBERG_TEST_POSTGRES_URL;

test('replaces disconnected checked-out and idle PostgreSQL clients', {
  skip: connectionString === undefined,
}, async () => {
  const admin = new Client({ connectionString });
  const adapter = createPostgreSQLPool(connectionString, { max: 2 });
  let held;
  await admin.connect();
  try {
    held = await adapter.pool.connect();
    const heldResult = await held.query('select pg_backend_pid() as pid');
    const heldPid = heldResult.rows[0].pid;
    const idlePid = (await adapter.pool.query(
      'select pg_backend_pid() as pid',
    )).rows[0].pid;
    assert.notEqual(heldPid, idlePid);
    for (const pid of [heldPid, idlePid]) {
      const result = await admin.query(
        'select pg_terminate_backend($1, 5000) as stopped', [pid],
      );
      assert.equal(result.rows[0].stopped, true);
    }
    await delay(25);
    await assert.rejects(held.query('select 1'));
    held.release();
    held = undefined;
    assert.equal((await adapter.pool.query('select 2 as n')).rows[0].n, 2);
    const next = await adapter.pool.connect();
    try {
      assert.equal((await next.query('select 3 as n')).rows[0].n, 3);
    } finally {
      next.release();
    }
  } finally {
    held?.release(true);
    await adapter.close();
    await admin.end();
  }
});
