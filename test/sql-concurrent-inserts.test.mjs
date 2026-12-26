import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { bearerToken, createSQLiteCatalogServer } from '../dist/index.js';
import { sqlInsertLockKey } from '../dist/catalog/sql/property-update.js';

test('insert scheduling keys resolve default namespaces and quoted paths', () => {
  const key = sqlInsertLockKey('INSERT INTO orders (id) VALUES (1)', ['sales']);
  assert.ok(key);
  assert.equal(
    sqlInsertLockKey('insert into "sales"."orders"(id) values (1)', []), key,
  );
  assert.equal(
    sqlInsertLockKey('INSERT INTO iceberg.sales.orders VALUES (2)', []), key,
  );
  assert.notEqual(
    sqlInsertLockKey('INSERT INTO orders VALUES (3)', ['other']), key,
  );
  assert.equal(sqlInsertLockKey('SELECT * FROM orders', ['sales']), undefined);
});

test('concurrent SQL inserts return success exactly once per distinct row', { timeout: 90000 }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'catalog-inserts-'));
  const token = randomUUID();
  const server = await createSQLiteCatalogServer({
    database: join(dir, 'db.sqlite'), warehouse: join(dir, 'wh'),
    authenticate: bearerToken(token),
    sql: { writeEnabled: true },
    logger: () => {},
  });
  t.after(async () => {
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });
  const { port } = await server.listen(0, '127.0.0.1');
  const send = async (path, data) => {
    const response = await fetch('http://127.0.0.1:' + port + '/v1/' + path, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer ' + token,
      },
      body: JSON.stringify(data),
    });
    const body = await response.text();
    assert.equal(response.status, 200, body);
    return JSON.parse(body);
  };
  const sql = (query, mode = 'execute') =>
    send('sql', { query, mode, namespace: ['sales'] });
  await send('namespaces', { namespace: ['sales'] });
  await sql('CREATE TABLE orders (id INT)');
  const ids = Array.from({ length: 10 }, (_, i) => i);
  await Promise.all(ids.map(id => sql(`INSERT INTO orders VALUES (${id})`)));
  const result = await sql('SELECT id FROM orders ORDER BY id', 'query');
  assert.deepEqual(result.rows.flat(), ids);
});
