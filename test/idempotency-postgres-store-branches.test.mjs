import assert from 'node:assert/strict';
import { test } from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import {
  openPostgreSQLCatalogIdempotencyStore,
} from '../dist/catalog/idempotency-postgres-store.js';

class PostgresPoolStub {
  poolQueries = [];
  clientQueries = [];
  releasedClients = 0;

  constructor(options = {}) {
    this.insertRows = options.insertRows ?? [{ idempotency_key: 'key' }];
    this.existingRows = options.existingRows ?? [];
    this.updateRowCount = options.updateRowCount ?? 1;
    this.clientFailure = options.clientFailure;
    this.connectError = options.connectError;
    this.failRollback = options.failRollback ?? false;
  }

  async query(sql, values = []) {
    this.poolQueries.push({ sql, values });
    if (sql.startsWith('UPDATE')) {
      return { rows: [], rowCount: this.updateRowCount };
    }
    return { rows: [], rowCount: 1 };
  }

  async connect() {
    if (this.connectError) {
      throw this.connectError;
    }
    return {
      query: async (sql, values = []) => {
        this.clientQueries.push({ sql, values });
        const failure = this.clientFailure?.(sql);
        if (failure) {
          throw failure;
        }
        if (sql === 'ROLLBACK' && this.failRollback) {
          throw new Error('rollback failed');
        }
        if (sql.startsWith('INSERT')) {
          return { rows: this.insertRows, rowCount: this.insertRows.length };
        }
        if (sql.startsWith('SELECT')) {
          return {
            rows: this.existingRows,
            rowCount: this.existingRows.length,
          };
        }
        return { rows: [], rowCount: 1 };
      },
      release: () => {
        this.releasedClients += 1;
      },
    };
  }
}

function request(overrides = {}) {
  return {
    key: 'key',
    scope: 'warehouse',
    fingerprint: 'fingerprint',
    lifetimeMs: 60_000,
    ...overrides,
  };
}

function storedResponse(overrides = {}) {
  return {
    fingerprint: 'fingerprint',
    state: 'complete',
    response_status: 201,
    response_status_text: 'Created',
    response_headers: JSON.stringify([['x-result', 'stored']]),
    response_body: Buffer.from('stored body'),
    ...overrides,
  };
}

async function openStore(pool) {
  return await openPostgreSQLCatalogIdempotencyStore(pool);
}

test(
  'initializes PostgreSQL idempotency storage and completes an owned claim',
  async () => {
  const pool = new PostgresPoolStub();
  const runtime = await openStore(pool);
  let executions = 0;

  const response = await runtime.store.run(request(), async () => {
    executions += 1;
    return new Response('created body', {
      status: 201,
      statusText: 'Created',
      headers: { 'x-result': 'new' },
    });
  });

  assert.equal(executions, 1);
  assert.equal(response.status, 201);
  assert.equal(response.statusText, 'Created');
  assert.equal(response.headers.get('x-result'), 'new');
  assert.equal(await response.text(), 'created body');
  assert.match(
    pool.poolQueries[0].sql,
    /CREATE TABLE IF NOT EXISTS iceberg_catalog_idempotency/u,
  );
  assert.match(
    pool.poolQueries[1].sql,
    /CREATE INDEX IF NOT EXISTS iceberg_catalog_idempotency_expires_at/u,
  );
  assert.deepEqual(
    pool.clientQueries.map(({ sql }) => sql.split(' ')[0]),
    ['BEGIN', 'DELETE', 'INSERT', 'COMMIT'],
  );
  const completion = pool.poolQueries.find(
    ({ sql }) => sql.startsWith('UPDATE'),
  );
  assert.equal(completion.values[1], 201);
  assert.equal(completion.values[2], 'Created');
  assert.equal(
    JSON.parse(completion.values[3]).some(([name]) => name === 'x-result'),
    true,
  );
  assert.equal(completion.values[4].toString(), 'created body');
  assert.equal(pool.releasedClients, 1);

  await runtime.close();
  },
);

test(
  'returns conflict or pending results when a claim already exists',
  async (t) => {
  const cases = [
    {
      name: 'missing row after the insert conflict',
      rows: [],
      status: 503,
    },
    {
      name: 'matching pending row',
      rows: [storedResponse({ state: 'pending' })],
      status: 503,
    },
    {
      name: 'different request fingerprint',
      rows: [storedResponse({ fingerprint: 'other' })],
      status: 422,
    },
  ];

  for (const item of cases) {
    await t.test(item.name, async () => {
      const pool = new PostgresPoolStub({
        insertRows: [],
        existingRows: item.rows,
      });
      const runtime = await openStore(pool);
      let executions = 0;

      const response = await runtime.store.run(request(), async () => {
        executions += 1;
        return new Response('must not run');
      });

      assert.equal(executions, 0);
      assert.equal(response.status, item.status);
      assert.equal(
        pool.clientQueries.some(({ sql }) => sql === 'COMMIT'),
        true,
      );
      assert.equal(
        pool.clientQueries.some(({ sql }) => sql === 'ROLLBACK'),
        false,
      );
      assert.equal(pool.releasedClients, 1);
      if (item.status === 503) {
        assert.equal(response.headers.get('retry-after'), '1');
      }
      await runtime.close();
    });
  }
  },
);

test(
  'replays a completed response from PostgreSQL bytes and headers',
  async () => {
  const pool = new PostgresPoolStub({
    insertRows: [],
    existingRows: [storedResponse({ response_status_text: null })],
  });
  const runtime = await openStore(pool);
  let executions = 0;

  const response = await runtime.store.run(request(), async () => {
    executions += 1;
    return new Response('must not run');
  });

  assert.equal(executions, 0);
  assert.equal(response.status, 201);
  assert.equal(response.statusText, '');
  assert.equal(response.headers.get('x-result'), 'stored');
  assert.equal(await response.text(), 'stored body');
  assert.equal(pool.clientQueries.at(-1).sql, 'COMMIT');
  assert.equal(pool.releasedClients, 1);
  await runtime.close();
  },
);

test('accepts headers returned as PostgreSQL arrays', async (t) => {
  for (const headers of [[['x-result', 'array']], []]) {
    await t.test(`${headers.length} stored headers`, async () => {
      const pool = new PostgresPoolStub({
        insertRows: [],
        existingRows: [storedResponse({ response_headers: headers })],
      });
      const runtime = await openStore(pool);

      const response = await runtime.store.run(
        request(),
        async () => new Response('must not run'),
      );

      assert.equal(response.status, 201);
      assert.equal(response.headers.get('x-result'), headers[0]?.[1] ?? null);
      await runtime.close();
    });
  }
});

test(
  'rejects corrupt PostgreSQL response headers and bodies after committing the read',
  async (t) => {
  const cases = [
    {
      name: 'invalid JSON headers',
      row: { response_headers: '{' },
      message: 'Stored idempotency response headers are invalid',
    },
    {
      name: 'non-array headers',
      row: { response_headers: '{}' },
      message: 'Stored idempotency response is invalid',
    },
    {
      name: 'malformed header tuple',
      row: { response_headers: '[null]' },
      message: 'Stored idempotency response is invalid',
    },
    {
      name: 'short header tuple',
      row: { response_headers: '[["x"]]' },
      message: 'Stored idempotency response is invalid',
    },
    {
      name: 'non-string header value',
      row: { response_headers: '[["x",1]]' },
      message: 'Stored idempotency response is invalid',
    },
    {
      name: 'non-string header name',
      row: { response_headers: '[[1,"value"]]' },
      message: 'Stored idempotency response is invalid',
    },
    {
      name: 'non-byte response body',
      row: { response_body: 'stored body' },
      message: 'Stored idempotency response is invalid',
    },
  ];

  for (const item of cases) {
    await t.test(item.name, async () => {
      const pool = new PostgresPoolStub({
        insertRows: [],
        existingRows: [storedResponse(item.row)],
      });
      const runtime = await openStore(pool);

      await assert.rejects(
        runtime.store.run(request(), async () => new Response('must not run')),
        (error) => {
          assert.equal(error instanceof IcebergError, true);
          assert.equal(error.icebergCode, 'INVALID_METADATA');
          assert.equal(error.message, item.message);
          return true;
        },
      );

      assert.equal(pool.clientQueries.at(-1).sql, 'COMMIT');
      assert.equal(
        pool.clientQueries.some(({ sql }) => sql === 'ROLLBACK'),
        false,
      );
      assert.equal(pool.releasedClients, 1);
      await runtime.close();
    });
  }
  },
);

test(
  'rolls back failed PostgreSQL claims and preserves the original error',
  async (t) => {
  const cases = [
    { command: 'BEGIN', insertRows: [{ idempotency_key: 'key' }] },
    { command: 'DELETE', insertRows: [{ idempotency_key: 'key' }] },
    { command: 'INSERT', insertRows: [{ idempotency_key: 'key' }] },
    { command: 'COMMIT', insertRows: [{ idempotency_key: 'key' }] },
    { command: 'SELECT', insertRows: [] },
  ];

  for (const item of cases) {
    await t.test(`when ${item.command} fails`, async () => {
      const original = new Error(`${item.command} failed`);
      const pool = new PostgresPoolStub({
        insertRows: item.insertRows,
        clientFailure: (sql) => sql.startsWith(item.command)
          ? original
          : undefined,
        failRollback: item.command === 'INSERT',
      });
      const runtime = await openStore(pool);

      await assert.rejects(
        runtime.store.run(request(), async () => new Response('must not run')),
        (error) => error === original,
      );

      assert.equal(
        pool.clientQueries.some(({ sql }) => sql === 'ROLLBACK'),
        true,
      );
      assert.equal(pool.releasedClients, 1);
      await runtime.close();
    });
  }
  },
);

test('does not release a client when connecting fails', async () => {
  const connectError = new Error('pool unavailable');
  const pool = new PostgresPoolStub({ connectError });
  const runtime = await openStore(pool);

  await assert.rejects(
    runtime.store.run(request(), async () => new Response('must not run')),
    (error) => error === connectError,
  );
  assert.equal(pool.releasedClients, 0);
  assert.equal(pool.clientQueries.length, 0);
  await runtime.close();
});

test('releases a failed or retryable PostgreSQL claim', async (t) => {
  await t.test('after execution throws', async () => {
    const pool = new PostgresPoolStub();
    const runtime = await openStore(pool);
    const original = new Error('upstream failed');

    await assert.rejects(
      runtime.store.run(request(), async () => { throw original; }),
      (error) => error === original,
    );

    const release = pool.poolQueries.find(
      ({ sql }) => sql.startsWith('DELETE') && sql.includes('owner'),
    );
    assert.deepEqual(release.values.slice(0, 2), ['warehouse', 'key']);
    assert.equal(release.values[2].length > 0, true);
    await runtime.close();
  });

  await t.test('after a retryable response', async () => {
    const pool = new PostgresPoolStub();
    const runtime = await openStore(pool);

    const response = await runtime.store.run(request(), async () =>
      new Response('retry', { status: 503 }));

    assert.equal(response.status, 503);
    assert.equal(
      pool.poolQueries.some(
        ({ sql }) => sql.startsWith('DELETE') && sql.includes('owner'),
      ),
      true,
    );
    await runtime.close();
  });
});

test(
  'rejects completion when the PostgreSQL claim no longer belongs to this request',
  async () => {
  const pool = new PostgresPoolStub({ updateRowCount: 0 });
  const runtime = await openStore(pool);

  await assert.rejects(
    runtime.store.run(request(), async () => new Response('created')),
    (error) => {
      assert.equal(error instanceof IcebergError, true);
      assert.equal(error.icebergCode, 'COMMIT_STATE_UNKNOWN');
      return true;
    },
  );
  assert.equal(
    pool.poolQueries.some(({ sql }) => sql.startsWith('UPDATE')),
    true,
  );
  await runtime.close();
  },
);
