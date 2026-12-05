// Scenario 29: server-side scan planning for a federated query engine.
//
// An ad-tech platform runs a federated SQL engine whose coordinator never
// reads manifests. It asks the catalog to plan every scan, pages through the
// plan tasks, hands the file tasks to stateless workers, and cancels plans
// it no longer needs. Workers read Parquet directly, apply the position
// deletes, equality deletes, and deletion vectors attached to each task, and
// evaluate the residual filter the catalog sends back. The platform team
// checks every planned row set against an oracle kept in plain JavaScript
// and against the TypeScript client's own planning: nested boolean filters,
// 700-value NOT IN lists, prefixes with LIKE metacharacters, partition
// transforms, 64-bit ids around 2^53, trimmed statistics, case-insensitive
// names, time travel by snapshot, tag, and branch across a column rename,
// incremental append ranges, pagination while writers keep committing,
// cancellation, expired and forged task tokens, and hostile filters that
// must fail with a 4xx without hurting the server.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { decodeParquet } from 'iceberg-typescript/parquet';
import { decodeDeletionVector } from 'iceberg-typescript/puffin';
import {
  collect,
  epochDay,
  seededRandom,
  startLakehouse,
} from './lakehouse.mjs';

const ns = ['ads'];
const sql = { namespace: ns };
const impressions = { namespace: ns, name: 'impressions' };
const budgets = { namespace: ns, name: 'budgets' };
const pageSize = 4;
const perDay = 4;
const batchCount = 3 * perDay;
const rowsPerBatch = 25;
const idBase = 2n ** 53n - 100n;
const regions = ['us-east', 'us_west', 'eu%central', 'apac'];
const campaigns = ['spring', 'Spring', 'summer_sale', 'summer-sale', 'c%off'];
const teams = ['ads', 'growth', 'brand', null];
const mergeOnRead = {
  'write.delete.mode': 'merge-on-read',
  'write.update.mode': 'merge-on-read',
  'write.merge.mode': 'merge-on-read',
};
const impressionSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'region', required: true, type: 'string' },
    { id: 3, name: 'campaign', required: false, type: 'string' },
    { id: 4, name: 'clicks', required: false, type: 'int' },
    { id: 5, name: 'ts', required: true, type: 'timestamptz' },
  ],
};
const budgetSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'k', required: true, type: 'long' },
    { id: 2, name: 'team', required: false, type: 'string' },
    { id: 3, name: 'cents', required: true, type: 'long' },
  ],
};
const positionDeleteSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 2_147_483_546, name: 'file_path', required: true, type: 'string' },
    { id: 2_147_483_545, name: 'pos', required: true, type: 'long' },
  ],
};
const microsPerDay = 86_400_000_000n;

const ids = (offset) => idBase + BigInt(offset);
const ref = (name) => ({ type: 'reference', name });
const byFirst = (left, right) => {
  if (left[0] === right[0]) {
    return 0;
  }
  return left[0] < right[0] ? -1 : 1;
};
const sortedRows = (rows) => [...rows].sort(byFirst);
const keyOf = (values) => JSON.stringify(values,
  (_, value) => (typeof value === 'bigint' ? `${value}n` : value));

function makeBatch(random, batch, firstId, day) {
  const hourMs = Date.UTC(2026, 10, 1 + day, (batch % 8) * 3);
  return Array.from({ length: rowsPerBatch }, (_, index) => ({
    id: firstId + BigInt(index),
    region: random.pick(regions),
    campaign: random.chance(0.15) ? null : random.pick(campaigns),
    clicks: random.chance(0.1) ? null : random.integer(0, 9),
    ts: BigInt(hourMs) * 1000n + BigInt(index),
  }));
}

/** Oracle projection of an impression row, before or after the rename. */
function impressionShape(row) {
  return [
    row.id,
    row.region,
    Object.hasOwn(row, 'campaign_name') ? row.campaign_name : row.campaign,
    row.clicks ?? null,
    row.ts,
  ];
}

function budgetShape(row) {
  return [row.k, row.team ?? null, row.cents];
}

/** Records every call so tests can see cancellations and expirations. */
function memoryPlanStore() {
  const plans = new Map();
  const tasks = new Map();
  const deleted = [];
  return {
    plans,
    tasks,
    deleted,
    async put(planId, value, taskIds) {
      plans.set(planId, value);
      for (const taskId of taskIds) {
        tasks.set(taskId, { planId, value });
      }
    },
    async get(planId) {
      return plans.get(planId);
    },
    async getTask(taskId) {
      return tasks.get(taskId);
    },
    async delete(planId) {
      deleted.push(planId);
      plans.delete(planId);
      for (const [taskId, task] of tasks) {
        if (task.planId === planId) {
          tasks.delete(taskId);
        }
      }
    },
  };
}

function microsFromIso(text) {
  const match = /^(.*T\d\d:\d\d:\d\d)(?:\.(\d{1,6}))?(.*)$/u.exec(text);
  assert.ok(match, `Unexpected timestamp literal ${text}`);
  const millis = Date.parse(`${match[1]}${match[3]}`);
  assert.ok(Number.isFinite(millis), `Unexpected timestamp literal ${text}`);
  return BigInt(millis) * 1000n + BigInt((match[2] ?? '').padEnd(6, '0'));
}

function literalValue(literal) {
  if (literal === null || typeof literal !== 'object') {
    return literal;
  }
  assert.equal(literal.type, 'literal', keyOf(literal));
  const value = literal.value;
  switch (literal['data-type']) {
    case 'long':
      return BigInt(value);
    case 'int':
      return Number(value);
    case 'string':
      return value;
    case 'date':
      return epochDay(value);
    case 'timestamptz':
      return microsFromIso(value);
    default:
      return assert.fail(`Unexpected literal ${keyOf(literal)}`);
  }
}

function termValue(expression, row) {
  if (expression?.type === 'reference') {
    assert.ok(Object.hasOwn(row, expression.name),
      `residual references unknown column ${expression.name}`);
    return row[expression.name] ?? null;
  }
  if (expression?.type === 'apply') {
    const [name] = expression.function.identifier;
    const values = expression.arguments.map((item) => termValue(item, row));
    if (name === 'day') {
      return values[0] === null ? null : Number(values[0] / microsPerDay);
    }
    if (name === 'truncate') {
      const [width, value] = values;
      return value === null
        ? null
        : [...value].slice(0, Number(width)).join('');
    }
    return assert.fail(`Unexpected residual function ${name}`);
  }
  return literalValue(expression);
}

function compare(op, left, right) {
  switch (op) {
    case 'eq':
      return left === right;
    case 'not-eq':
      return left !== right;
    case 'lt':
      return left < right;
    case 'lt-eq':
      return left <= right;
    case 'gt':
      return left > right;
    case 'gt-eq':
      return left >= right;
    case 'starts-with':
      return left.startsWith(right);
    case 'not-starts-with':
      return !left.startsWith(right);
    default:
      return assert.fail(`Unexpected residual operator ${op}`);
  }
}

/**
 * Evaluates a residual filter in its REST JSON form with three-valued
 * logic, the way a federated worker would. Returns true, false, or null.
 */
function evaluate(expression, row) {
  if (typeof expression === 'boolean') {
    return expression;
  }
  switch (expression.type) {
    case 'true':
      return true;
    case 'false':
      return false;
    case 'and': {
      const left = evaluate(expression.left, row);
      const right = evaluate(expression.right, row);
      if (left === false || right === false) {
        return false;
      }
      return left === null || right === null ? null : true;
    }
    case 'or': {
      const left = evaluate(expression.left, row);
      const right = evaluate(expression.right, row);
      if (left === true || right === true) {
        return true;
      }
      return left === null || right === null ? null : false;
    }
    case 'not': {
      const value = evaluate(expression.child, row);
      return value === null ? null : !value;
    }
    case 'is-null':
      return termValue(expression.child, row) === null;
    case 'not-null':
      return termValue(expression.child, row) !== null;
    case 'in': {
      const value = termValue(expression.child, row);
      if (value === null) {
        return null;
      }
      const values = expression.values.map(literalValue);
      if (values.some((item) => item === value)) {
        return true;
      }
      return values.includes(null) ? null : false;
    }
    case 'not-in': {
      const value = termValue(expression.child, row);
      if (value === null) {
        return null;
      }
      const values = expression.values.map(literalValue);
      if (values.some((item) => item === value)) {
        return false;
      }
      return values.includes(null) ? null : true;
    }
    default: {
      const left = termValue(expression.left, row);
      const right = termValue(expression.right, row);
      if (left === null || right === null) {
        return null;
      }
      return compare(expression.type, left, right);
    }
  }
}

/** Plans a scan over REST and follows every plan task page. */
async function planAll(lake, name, body) {
  const base = `/v1/namespaces/ads/tables/${name}`;
  const first = await lake.rest('POST', `${base}/plan`, body);
  if (first.status !== 200) {
    assert.fail(`plan ${keyOf(body).slice(0, 200)} -> ${keyOf(first.body)}`);
  }
  assert.equal(first.body.status, 'completed');
  const tokens = first.body['plan-tasks'] ?? [];
  const pages = [first.body];
  for (const token of tokens) {
    const page = await lake.rest('POST', `${base}/tasks`,
      { 'plan-task': token });
    if (page.status !== 200) {
      assert.fail(`tasks ${token} -> ${keyOf(page.body)}`);
    }
    pages.push(page.body);
  }
  const tasks = pages.flatMap((page) => page['file-scan-tasks']
    .map((task) => ({
      ...task,
      deletes: task['delete-file-references'].map((index) => {
        const deletion = page['delete-files'][index];
        assert.ok(deletion, `dangling delete reference ${index}`);
        return deletion;
      }),
    })));
  return { first: first.body, planId: first.body['plan-id'], tokens, tasks };
}

const dataPaths = (tasks) =>
  tasks.map((task) => task['data-file']['file-path']).sort();

/**
 * A federated worker: reads each planned data file, applies the attached
 * deletes, and keeps the rows that satisfy the task's residual filter.
 */
async function workerRows(tasks, schema) {
  const cache = new Map();
  const load = async (location) => {
    if (!cache.has(location)) {
      cache.set(location, await readFile(fileURLToPath(location)));
    }
    return cache.get(location);
  };
  const rows = [];
  for (const task of tasks) {
    const file = task['data-file'];
    assert.equal(file.content, 'data');
    assert.equal(BigInt(task.start), 0n);
    assert.equal(BigInt(task.length), BigInt(file['file-size-in-bytes']));
    const data = await decodeParquet(await load(file['file-path']), schema);
    assert.equal(BigInt(data.length), BigInt(file['record-count']));
    const deleted = new Set();
    const equality = [];
    for (const deletion of task.deletes) {
      const bytes = await load(deletion['file-path']);
      if (deletion.content === 'equality-deletes') {
        const fields = deletion['equality-ids'].map((id) =>
          schema.fields.find((field) => field.id === id));
        const keys = await decodeParquet(bytes,
          { type: 'struct', 'schema-id': 0, fields });
        const names = fields.map(({ name }) => name);
        equality.push({
          names,
          keys: new Set(keys.map((key) =>
            keyOf(names.map((name) => key[name] ?? null)))),
        });
      } else if (deletion['file-format'] === 'PUFFIN') {
        assert.equal(deletion['referenced-data-file'], file['file-path']);
        const offset = Number(deletion['content-offset']);
        const size = Number(deletion['content-size-in-bytes']);
        const vector = decodeDeletionVector(
          bytes.subarray(offset, offset + size));
        for (const position of vector.positions()) {
          deleted.add(position);
        }
      } else {
        assert.equal(deletion.content, 'position-deletes');
        const entries = await decodeParquet(bytes, positionDeleteSchema);
        for (const { file_path: path, pos } of entries) {
          if (path === file['file-path']) {
            deleted.add(pos);
          }
        }
      }
    }
    const residual = task['residual-filter'];
    for (const [position, row] of data.entries()) {
      if (deleted.has(BigInt(position))) {
        continue;
      }
      if (equality.some(({ names, keys }) =>
        keys.has(keyOf(names.map((name) => row[name] ?? null))))) {
        continue;
      }
      if (residual === undefined || evaluate(residual, row) === true) {
        rows.push(row);
      }
    }
  }
  return rows;
}

/** Maps each data file to its delete files as `path@offset` strings. */
function deleteAttachments(entries) {
  return Object.fromEntries(entries.map(([path, deletes]) => [
    path,
    deletes.map((item) => `${item.path}@${item.offset ?? ''}`).sort(),
  ]).sort(byFirst));
}

function serverAttachments(tasks) {
  return deleteAttachments(tasks.map((task) => [
    task['data-file']['file-path'],
    task.deletes.map((item) => ({
      path: item['file-path'],
      offset: item['content-offset'] === undefined
        ? undefined
        : BigInt(item['content-offset']),
    })),
  ]));
}

function clientAttachments(tasks) {
  return deleteAttachments(tasks.map((task) => [
    task.file.path,
    task.deletes.map(({ file }) => ({
      path: file.path,
      offset: file.contentOffset ?? undefined,
    })),
  ]));
}

test('29 server-side scan planning for a federated query engine', async (t) => {
  const store = memoryPlanStore();
  const lake = await startLakehouse(t, {
    scanPlanning: { store, batchSize: pageSize },
    limits: { http: { maxRequestBodyBytes: 512 * 1024 } },
  });
  const catalog = await lake.connect();
  const random = seededRandom(2929);
  const plan = (name, body) =>
    lake.rest('POST', `/v1/namespaces/ads/tables/${name}/plan`, body);
  const failedRequests = () => lake.server.getMetrics().failedRequests;

  // Oracle state.
  let mainRows = [];
  const appendedRows = [];
  const batchFiles = [];
  const snapshotAfter = [];
  let nextId = 0;
  let tagSnapshot;
  let branchRows;
  let branchHead;
  const budgetModel = [];
  const budgetFiles = [];

  const newFiles = async (table, known) => {
    const files = (await lake.rows(
      `SELECT file_path FROM ${table}.files WHERE content = 0`, sql)).flat();
    return files.filter((path) => !known.includes(path));
  };
  const currentSnapshot = async (id = impressions) =>
    (await catalog.loadTableMetadata(id)).metadata['current-snapshot-id'];
  const appendBatch = async (batch, day) => {
    const rows = makeBatch(random, batch, ids(nextId), day);
    nextId += rows.length;
    const { metadata } = await catalog.append(impressions, rows);
    snapshotAfter[batch] = metadata['current-snapshot-id'];
    mainRows.push(...rows);
    appendedRows.push(...rows);
  };
  // Maps each data file to its batch through its exact lower id bound.
  const locateFiles = async () => {
    const { tasks } = await planAll(lake, 'impressions',
      { 'stats-fields': ['id'] });
    for (const task of tasks) {
      const file = task['data-file'];
      const low = Buffer.from(file['lower-bounds'].values[0], 'hex')
        .readBigInt64LE(0);
      batchFiles[Number((low - idBase) / BigInt(rowsPerBatch))] =
        file['file-path'];
    }
    assert.equal(tasks.length, batchFiles.length, 'one data file per batch');
    assert.equal(new Set(batchFiles).size, batchFiles.length);
  };
  const oracle = (rows, predicate = () => true) =>
    sortedRows(rows.filter(predicate).map(impressionShape));
  const worker = async (tasks, schema) => sortedRows(
    (await workerRows(tasks, schema)).map(impressionShape));

  await t.test('land three days of three-hour batches and advertise the planning routes', async () => {
    const config = await lake.rest('GET', '/v1/config');
    const table = 'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}';
    for (const endpoint of [
      `${table}/plan`,
      `${table}/tasks`,
      'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}',
      'DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/' +
        '{plan-id}',
    ]) {
      assert.ok(config.body.endpoints.includes(endpoint), endpoint);
    }
    assert.equal(
      config.body.defaults['rest-scan-planning.start-snapshot-inclusive'],
      'true',
    );

    await catalog.createNamespace(ns, { owner: 'federation' });
    await catalog.createTable(impressions, impressionSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 5,
          'field-id': 1000,
          name: 'ts_day',
          transform: 'day',
        }],
      },
      properties: mergeOnRead,
    });
    // Planning a table without snapshots is an empty, inline plan.
    const empty = await plan('impressions', {});
    assert.equal(empty.status, 200);
    assert.deepEqual(empty.body['file-scan-tasks'], []);
    assert.equal(empty.body['plan-id'], undefined);
    assert.equal(empty.body['plan-tasks'], undefined);

    for (let batch = 0; batch < batchCount; batch += 1) {
      await appendBatch(batch, Math.floor(batch / perDay));
    }
    await locateFiles();
    tagSnapshot = snapshotAfter[perDay - 1];
    await catalog.setRef(impressions, 'day1_close', tagSnapshot, 'tag');

    await catalog.createTable(budgets, budgetSchema, {
      formatVersion: 3,
      properties: mergeOnRead,
    });
    for (let file = 0; file < 3; file += 1) {
      const rows = Array.from({ length: 40 }, (_, index) => ({
        k: BigInt(file * 1000 + index),
        team: teams[(index + file) % teams.length],
        cents: BigInt(random.integer(0, 1_000_000)),
      }));
      await catalog.append(budgets, rows);
      const [path] = await newFiles('budgets', budgetFiles);
      budgetFiles.push(path);
      budgetModel.push(...rows.map((row, position) =>
        ({ ...row, path, position })));
    }
    const [[count, crossing]] = await lake.rows(
      'SELECT COUNT(*), COUNT_IF(id > 9007199254740992) FROM impressions',
      sql);
    assert.equal(count, BigInt(batchCount * rowsPerBatch));
    assert.equal(crossing, BigInt(batchCount * rowsPerBatch - 101));
  });

  await t.test('page a deferred plan without gaps, duplicates, or drift', async () => {
    const failedBefore = failedRequests();
    const first = await plan('impressions', {});
    assert.equal(first.status, 200);
    const planId = first.body['plan-id'];
    assert.equal(typeof planId, 'string');
    assert.equal(first.body['file-scan-tasks'].length, pageSize);
    const tokens = first.body['plan-tasks'];
    assert.equal(tokens.length, Math.ceil((batchCount - pageSize) / pageSize));
    assert.equal(new Set(tokens).size, tokens.length);

    // A writer lands another batch while the coordinator is still paging.
    const plannedRows = [...mainRows];
    await appendBatch(batchCount, 3);
    await locateFiles();

    const polled = await lake.rest('GET',
      `/v1/namespaces/ads/tables/impressions/plan/${planId}`);
    assert.equal(polled.status, 200);
    assert.deepEqual(polled.body['plan-tasks'], tokens);
    assert.deepEqual(dataPaths(polled.body['file-scan-tasks']),
      dataPaths(first.body['file-scan-tasks']));

    const pages = [first.body];
    for (const token of [...tokens].reverse()) {
      const page = await lake.rest('POST',
        '/v1/namespaces/ads/tables/impressions/tasks', { 'plan-task': token });
      assert.equal(page.status, 200);
      pages.push(page.body);
    }
    // Fetching a page again is safe and returns the same tasks.
    const again = await lake.rest('POST',
      '/v1/namespaces/ads/tables/impressions/tasks',
      { 'plan-task': tokens.at(-1) });
    assert.deepEqual(again.body, pages[1]);

    const tasks = pages.flatMap((page) => page['file-scan-tasks']
      .map((task) => ({ ...task, deletes: [] })));
    const paths = dataPaths(tasks);
    assert.equal(new Set(paths).size, paths.length, 'no duplicate tasks');
    assert.deepEqual(paths, batchFiles.slice(0, batchCount).sort());
    assert.ok(!paths.includes(batchFiles[batchCount]),
      'the plan stays on the snapshot it planned');
    assert.equal(tasks.reduce((sum, task) =>
      sum + BigInt(task['data-file']['record-count']), 0n),
    BigInt(plannedRows.length));
    assert.deepEqual(await worker(tasks, impressionSchema),
      oracle(plannedRows));

    // A fresh plan sees the new batch.
    const fresh = await planAll(lake, 'impressions', {});
    assert.deepEqual(dataPaths(fresh.tasks), [...batchFiles].sort());

    // The advisory row target sizes the inline page.
    const hinted = async (rows) => (await plan('impressions',
      { 'min-rows-requested': rows })).body;
    assert.equal((await hinted(60))['file-scan-tasks'].length, 3);
    const none = await hinted(0);
    assert.equal(none['file-scan-tasks'].length, 0);
    assert.equal(none['plan-tasks'].length,
      Math.ceil(batchFiles.length / pageSize));
    assert.equal((await hinted(2n ** 63n - 1n))['file-scan-tasks'].length,
      pageSize);
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('cancel plans and refuse foreign, stale, expired, and forged task tokens', async () => {
    const failedBefore = failedRequests();
    const tables = '/v1/namespaces/ads/tables';
    const mine = (await plan('impressions', {})).body;
    const theirs = (await plan('budgets', { 'min-rows-requested': 0 })).body;
    assert.equal(theirs['plan-tasks'].length, 1);

    // A plan and its tokens belong to the table that planned them.
    const foreign = [
      await lake.rest('GET', `${tables}/impressions/plan/${theirs['plan-id']}`),
      await lake.rest('POST', `${tables}/impressions/tasks`,
        { 'plan-task': theirs['plan-tasks'][0] }),
      await lake.rest('DELETE',
        `${tables}/impressions/plan/${theirs['plan-id']}`),
    ];
    for (const response of foreign) {
      assert.equal(response.status, 404);
      assert.equal(response.body.error.type, 'NoSuchPlanIdException');
    }
    assert.equal((await lake.rest('GET',
      `${tables}/budgets/plan/${theirs['plan-id']}`)).status, 200);

    for (const token of ['__proto__', 'constructor', 'toString',
      '../../plan', `${mine['plan-tasks'][0]}x`, '\u0000']) {
      const response = await lake.rest('POST', `${tables}/impressions/tasks`,
        { 'plan-task': token });
      assert.equal(response.status, 404, token);
    }
    for (const body of [{}, { 'plan-task': 5 }, { 'plan-task': null },
      { 'plan-task': [mine['plan-tasks'][0]] }]) {
      const response = await lake.rest('POST', `${tables}/impressions/tasks`,
        body);
      assert.equal(response.status, 400, JSON.stringify(body));
    }
    for (const planId of ['__proto__', '..%2Fx', 'constructor']) {
      const response = await lake.rest('GET',
        `${tables}/impressions/plan/${planId}`);
      assert.equal(response.status, 404, planId);
    }

    // Cancelling a plan kills every outstanding token.
    const cancelled = await lake.rest('DELETE',
      `${tables}/impressions/plan/${mine['plan-id']}`);
    assert.equal(cancelled.status, 204);
    assert.equal(store.plans.has(mine['plan-id']), false);
    const gone = await lake.rest('GET',
      `${tables}/impressions/plan/${mine['plan-id']}`);
    assert.equal(gone.status, 404);
    assert.equal(gone.body.error.type, 'NoSuchPlanIdException');
    for (const token of mine['plan-tasks']) {
      assert.equal(store.tasks.has(token), false);
      const response = await lake.rest('POST', `${tables}/impressions/tasks`,
        { 'plan-task': token });
      assert.equal(response.status, 404);
    }
    assert.equal((await lake.rest('DELETE',
      `${tables}/impressions/plan/${mine['plan-id']}`)).status, 404);

    // A plan whose lifetime has passed (for example after a clock jump) is
    // removed on first touch.
    const planId = theirs['plan-id'];
    const stored = parseIcebergJson(store.plans.get(planId));
    stored.expiresAt = Date.now() - 1;
    const stale = stringifyIcebergJson(stored);
    store.plans.set(planId, stale);
    for (const task of store.tasks.values()) {
      if (task.planId === planId) {
        task.value = stale;
      }
    }
    const expired = await lake.rest('POST', `${tables}/budgets/tasks`,
      { 'plan-task': theirs['plan-tasks'][0] });
    assert.equal(expired.status, 404);
    assert.ok(store.deleted.includes(planId));
    assert.equal((await lake.rest('GET',
      `${tables}/budgets/plan/${planId}`)).status, 404);
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('match the oracle for nested, set, prefix, transform, and 64-bit filters', async () => {
    const failedBefore = failedRequests();
    const notInIds = Array.from({ length: 700 }, (_, index) => ids(index * 3));
    const notInSet = new Set(notInIds);
    const dayTwo = '2026-11-02';
    const dayTwoFiles = batchFiles.slice(perDay, 2 * perDay).sort();
    const cases = [
      {
        name: 'nested and/or/not',
        filter: {
          type: 'or',
          left: {
            type: 'and',
            left: { type: 'in', term: 'region', values: ['us-east', 'apac'] },
            right: {
              type: 'not',
              child: { type: 'lt', term: 'id', value: ids(300) },
            },
          },
          right: { type: 'is-null', term: 'campaign' },
        },
        where: {
          op: 'or',
          predicates: [
            {
              op: 'and',
              predicates: [
                { op: 'in', column: 'region', values: ['us-east', 'apac'] },
                {
                  op: 'not',
                  predicate: { op: 'lt', column: 'id', value: ids(300) },
                },
              ],
            },
            { op: 'is-null', column: 'campaign' },
          ],
        },
        keep: (row) => (['us-east', 'apac'].includes(row.region) &&
          row.id >= ids(300)) || row.campaign === null,
      },
      {
        name: '700-value NOT IN with a second NOT IN',
        filter: {
          type: 'and',
          left: { type: 'not-in', term: 'id', values: notInIds },
          right: { type: 'not-in', term: 'region', values: ['apac'] },
        },
        keep: (row) => !notInSet.has(row.id) && row.region !== 'apac',
      },
      {
        name: 'prefixes with LIKE metacharacters',
        filter: {
          type: 'or',
          left: { type: 'starts-with', term: 'region', value: 'us_' },
          right: {
            type: 'and',
            left: { type: 'starts-with', term: 'campaign', value: 'summer_' },
            right: { type: 'not-starts-with', term: 'region', value: 'eu%' },
          },
        },
        keep: (row) => row.region.startsWith('us_') ||
          (row.campaign !== null && row.campaign.startsWith('summer_') &&
            !row.region.startsWith('eu%')),
      },
      {
        name: 'day transform in the legacy term form',
        filter: {
          type: 'eq',
          term: { type: 'transform', transform: 'day', term: 'ts' },
          value: dayTwo,
        },
        keep: (row) => Number(row.ts / microsPerDay) === epochDay(dayTwo),
      },
      {
        name: 'day transform in the function form',
        filter: {
          type: 'eq',
          left: {
            type: 'apply',
            function: { catalog: 'iceberg_functions', identifier: ['day'] },
            arguments: [ref('ts')],
          },
          right: { type: 'literal', 'data-type': 'date', value: dayTwo },
        },
        keep: (row) => Number(row.ts / microsPerDay) === epochDay(dayTwo),
      },
      {
        // A source-column range prunes to the day-two partition exactly.
        name: 'timestamp range on the partition source',
        filter: {
          type: 'and',
          left: {
            type: 'gt-eq',
            term: 'ts',
            value: `${dayTwo}T00:00:00.000000+00:00`,
          },
          right: {
            type: 'lt',
            term: 'ts',
            value: '2026-11-03T00:00:00.000000+00:00',
          },
        },
        keep: (row) => Number(row.ts / microsPerDay) === epochDay(dayTwo),
        files: dayTwoFiles,
        // The day-two partition proves the whole filter, so nothing is
        // left for the worker to evaluate.
        residual: false,
      },
      {
        name: 'truncate transform on a string',
        filter: {
          type: 'and',
          left: {
            type: 'eq',
            term: { type: 'transform', transform: 'truncate[3]',
              term: 'region' },
            value: 'us_',
          },
          right: { type: 'not-null', term: 'clicks' },
        },
        keep: (row) => row.region === 'us_west' && row.clicks !== null,
      },
      {
        name: '64-bit ids around 2^53',
        filter: {
          type: 'or',
          left: { type: 'eq', term: 'id', value: 2n ** 53n + 1n },
          right: {
            type: 'in',
            term: 'id',
            values: [2n ** 53n + 3n, 2n ** 53n - 1n],
          },
        },
        keep: (row) => [2n ** 53n + 1n, 2n ** 53n + 3n, 2n ** 53n - 1n]
          .includes(row.id),
        files: [batchFiles[3], batchFiles[4]].sort(),
        rows: 3,
      },
      {
        name: 'null checks',
        filter: {
          type: 'and',
          left: { type: 'is-null', term: 'campaign' },
          right: { type: 'not', child: { type: 'is-null', term: 'clicks' } },
        },
        keep: (row) => row.campaign === null && row.clicks !== null,
      },
      { name: 'constant false', filter: false, keep: () => false, files: [] },
      {
        name: 'false literal',
        filter: { type: 'false' },
        keep: () => false,
        files: [],
      },
    ];
    for (const item of cases) {
      const planned = await planAll(lake, 'impressions',
        { filter: item.filter });
      const expected = oracle(mainRows, item.keep);
      if (item.rows !== undefined) {
        assert.equal(expected.length, item.rows, item.name);
      }
      const paths = dataPaths(planned.tasks);
      if (item.files) {
        assert.deepEqual(paths, item.files, item.name);
      }
      for (const task of planned.tasks) {
        assert.equal(task['residual-filter'] !== undefined,
          item.residual !== false, item.name);
      }
      // Every file holding a matching row is planned.
      const needed = new Set(mainRows.filter(item.keep).map((row) =>
        batchFiles[Number((row.id - idBase) / BigInt(rowsPerBatch))]));
      for (const path of needed) {
        assert.ok(paths.includes(path), `${item.name} misses ${path}`);
      }
      assert.deepEqual(await worker(planned.tasks, impressionSchema),
        expected, item.name);
      if (item.where) {
        const client = await (await catalog.openTable(impressions))
          .planFiles({ where: item.where });
        assert.deepEqual(paths, client.map(({ file }) => file.path).sort());
        for (const planning of ['server', 'client']) {
          const rows = await collect(catalog.scan(impressions, {
            where: item.where,
            planning,
          }));
          assert.deepEqual(sortedRows(rows.map(impressionShape)), expected,
            `${item.name} through ${planning} planning`);
        }
      }
    }
    // The residual keeps every 64-bit literal exact.
    const exact = await planAll(lake, 'impressions', {
      filter: cases.find(({ name }) => name.startsWith('64-bit')).filter,
    });
    for (const task of exact.tasks) {
      const residual = task['residual-filter'];
      assert.equal(BigInt(residual.left.right.value), 2n ** 53n + 1n);
      assert.equal(typeof residual.left.right.value, 'bigint');
      assert.deepEqual(
        residual.right.values.map(({ value }) => BigInt(value)),
        [2n ** 53n + 3n, 2n ** 53n - 1n],
      );
    }
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('project columns, trim statistics, and match names case-insensitively', async () => {
    const failedBefore = failedRequests();
    const all = dataPaths((await planAll(lake, 'impressions', {})).tasks);
    const projected = await planAll(lake, 'impressions',
      { select: ['campaign', 'id'] });
    assert.deepEqual(dataPaths(projected.tasks), all);

    const trimmed = await planAll(lake, 'impressions',
      { 'stats-fields': ['id', 'ts'] });
    for (const task of trimmed.tasks) {
      const file = task['data-file'];
      for (const metric of ['lower-bounds', 'upper-bounds', 'value-counts',
        'null-value-counts', 'column-sizes']) {
        assert.deepEqual(file[metric].keys, [1, 5], metric);
      }
      // The bounds are exact little-endian longs even past 2^53.
      const batch = batchFiles.indexOf(file['file-path']);
      const bound = (metric) => Buffer.from(file[metric].values[0], 'hex')
        .readBigInt64LE(0);
      assert.equal(bound('lower-bounds'), ids(batch * rowsPerBatch));
      assert.equal(bound('upper-bounds'),
        ids(batch * rowsPerBatch + rowsPerBatch - 1));
    }
    const bare = await planAll(lake, 'impressions', { 'stats-fields': [] });
    for (const task of bare.tasks) {
      for (const metric of ['lower-bounds', 'upper-bounds', 'value-counts',
        'null-value-counts', 'column-sizes']) {
        assert.equal(Object.hasOwn(task['data-file'], metric), false, metric);
      }
    }

    const insensitive = await planAll(lake, 'impressions', {
      'case-sensitive': false,
      select: ['REGION', 'Id'],
      'stats-fields': ['ID'],
      filter: { type: 'eq', term: 'Region', value: 'apac' },
    });
    for (const task of insensitive.tasks) {
      assert.deepEqual(task['residual-filter'].left, ref('region'));
      assert.deepEqual(task['data-file']['lower-bounds'].keys, [1]);
    }
    assert.deepEqual(await worker(insensitive.tasks, impressionSchema),
      oracle(mainRows, (row) => row.region === 'apac'));

    for (const body of [
      { select: ['REGION'] },
      { select: ['region', 'nope'] },
      { 'stats-fields': ['nope'] },
      { 'stats-fields': ['ID'] },
      { 'case-sensitive': 'false' },
      { 'use-snapshot-schema': 1 },
      { select: 'region' },
    ]) {
      const response = await plan('impressions', body);
      assert.equal(response.status, 400, JSON.stringify(body));
      assert.equal(response.body.error.type, 'BadRequestException');
    }
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('time travel by snapshot, tag, and branch across a column rename', async () => {
    const failedBefore = failedRequests();
    const dayOne = mainRows.slice(0, perDay * rowsPerBatch);
    await lake.execute(
      'ALTER TABLE impressions RENAME COLUMN campaign TO campaign_name', sql);
    await lake.execute('ALTER TABLE impressions ADD COLUMN device STRING',
      sql);
    const evolved = (await catalog.loadTableMetadata(impressions)).metadata;
    const currentSchema = evolved.schemas.find((schema) =>
      schema['schema-id'] === evolved['current-schema-id']);

    // Late day-one data is backfilled on a branch cut from the close tag.
    await catalog.setRef(impressions, 'backfill', tagSnapshot, 'branch');
    branchRows = [...dayOne];
    for (const batch of [8, 9]) {
      const rows = makeBatch(random, batch, ids(nextId), 0).map((row) => {
        const { campaign, ...rest } = row;
        return { ...rest, campaign_name: campaign, device: 'kiosk' };
      });
      nextId += rows.length;
      await catalog.append(impressions, rows, { branch: 'backfill' });
      branchRows.push(...rows.map(({ campaign_name: campaign, ...rest }) =>
        ({ ...rest, campaign })));
    }
    branchHead = (await catalog.loadTableMetadata(impressions)).metadata
      .refs.backfill['snapshot-id'];

    // The close tag, planned with its own schema and the old column name.
    const summer = {
      type: 'starts-with',
      term: 'campaign',
      value: 'summer',
    };
    const tagged = await planAll(lake, 'impressions', {
      'snapshot-id': tagSnapshot,
      'use-snapshot-schema': true,
      filter: summer,
    });
    const tagFiles = batchFiles.slice(0, perDay).sort();
    for (const path of dataPaths(tagged.tasks)) {
      assert.ok(tagFiles.includes(path), path);
    }
    assert.deepEqual(await worker(tagged.tasks, impressionSchema),
      oracle(dayOne, (row) => row.campaign?.startsWith('summer') === true));
    // Without the snapshot schema the old name is unknown.
    const oldName = await plan('impressions', {
      'snapshot-id': tagSnapshot,
      select: ['campaign'],
    });
    assert.equal(oldName.status, 400);
    assert.match(oldName.body.error.message, /campaign/u);
    const newName = await planAll(lake, 'impressions', {
      'snapshot-id': tagSnapshot,
      select: ['campaign_name', 'device'],
    });
    assert.deepEqual(dataPaths(newName.tasks), tagFiles);
    assert.deepEqual(await worker(newName.tasks, currentSchema),
      oracle(dayOne));

    const branch = await planAll(lake, 'impressions',
      { 'snapshot-id': branchHead });
    assert.equal(branch.tasks.length, perDay + 2);
    assert.deepEqual(await worker(branch.tasks, currentSchema),
      oracle(branchRows));
    for (const planning of ['server', 'client']) {
      const rows = await collect(catalog.scan(impressions,
        { ref: 'backfill', planning }));
      assert.deepEqual(sortedRows(rows.map(impressionShape)),
        oracle(branchRows), planning);
      const tag = await collect(catalog.scan(impressions,
        { ref: 'day1_close', planning, columns: ['id', 'campaign'] }));
      assert.deepEqual(
        tag.map(({ id, campaign }) => [id, campaign]).sort(byFirst),
        dayOne.map(({ id, campaign }) => [id, campaign]).sort(byFirst),
      );
    }

    // Snapshot ids are 64-bit: exact or rejected, never rounded.
    const raw = async (text) => {
      const response = await fetch(
        `${lake.base}/v1/namespaces/ads/tables/impressions/plan`,
        { method: 'POST', headers: lake.headers(), body: text });
      return { status: response.status, body: await response.json() };
    };
    assert.equal((await raw(`{"snapshot-id":${tagSnapshot}}`)).status, 200);
    if (BigInt(Number(tagSnapshot)) !== tagSnapshot) {
      const rounded = await raw(`{"snapshot-id":${Number(tagSnapshot)}}`);
      assert.equal(rounded.status, 400);
      assert.match(rounded.body.error.message, /Unknown snapshot/u);
    }
    for (const value of [`"${tagSnapshot}"`, '1e19', '9223372036854775808',
      '-9223372036854775809', '1.5', 'null', 'true', '-1', '0']) {
      const response = await raw(`{"snapshot-id":${value}}`);
      assert.equal(response.status, 400, value);
      assert.equal(response.body.error.type, 'BadRequestException');
    }
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('attach position deletes, equality deletes, and deletion vectors to the right tasks', async () => {
    const failedBefore = failedRequests();
    const evolved = (await catalog.loadTableMetadata(impressions)).metadata;
    const currentSchema = evolved.schemas.find((schema) =>
      schema['schema-id'] === evolved['current-schema-id']);
    // v2 merge-on-read: SQL DELETE and UPDATE write position delete files.
    const beforeDelete = await currentSnapshot();
    await lake.execute('DELETE FROM impressions WHERE clicks = 0', sql);
    const afterDelete = await currentSnapshot();
    const updated = mainRows.find((row, index) =>
      index >= 7 * rowsPerBatch && row.clicks !== 0);
    await lake.execute('UPDATE impressions SET clicks = 42 WHERE id = $1',
      { ...sql, parameters: [updated.id] });
    mainRows = mainRows.filter((row) => row.clicks !== 0)
      .map((row) => (row.id === updated.id ? { ...row, clicks: 42 } : row));
    const changed = await planAll(lake, 'impressions', {});
    const withDeletes = changed.tasks.filter((task) => task.deletes.length);
    assert.ok(withDeletes.length >= batchCount / 2);
    for (const task of withDeletes) {
      for (const deletion of task.deletes) {
        assert.equal(deletion.content, 'position-deletes');
        assert.ok(BigInt(deletion['data-sequence-number']) >=
          BigInt(task['data-sequence-number']));
      }
    }
    assert.deepEqual(await worker(changed.tasks, currentSchema),
      oracle(mainRows));
    const client = await (await catalog.openTable(impressions)).planFiles();
    assert.deepEqual(serverAttachments(changed.tasks),
      clientAttachments(client));

    // v3: two deletion vectors share one Puffin file, an equality delete
    // removes a team (including its NULL key), and later rows survive it.
    await catalog.deletePositions(budgets, [
      { path: budgetFiles[0], position: 3n },
      { path: budgetFiles[0], position: 17n },
      { path: budgetFiles[1], position: 0n },
      { path: budgetFiles[1], position: 39n },
    ]);
    const dropped = (row) =>
      (row.path === budgetFiles[0] && [3, 17].includes(row.position)) ||
      (row.path === budgetFiles[1] && [0, 39].includes(row.position));
    await catalog.deleteEqual(budgets, ['team'],
      [{ team: 'growth' }, { team: null }]);
    const late = [
      { k: 9_000n, team: 'growth', cents: 1n },
      { k: 9_001n, team: null, cents: 2n },
    ];
    await catalog.append(budgets, late);
    // A second delete on the same file must replace its vector.
    const victim = budgetModel.find((row) => row.path === budgetFiles[0] &&
      row.position === 4);
    assert.equal(victim.team, 'ads');
    await lake.execute('DELETE FROM budgets WHERE k = $1',
      { ...sql, parameters: [victim.k] });
    const survivors = [
      ...budgetModel.filter((row) => !dropped(row) &&
        row.team !== 'growth' && row.team !== null && row.k !== victim.k),
      ...late,
    ];
    const planned = await planAll(lake, 'budgets', {});
    for (const task of planned.tasks) {
      const vectors = task.deletes.filter((item) =>
        item['file-format'] === 'PUFFIN');
      assert.ok(vectors.length <= 1, 'at most one vector per data file');
      const equality = task.deletes.filter((item) =>
        item.content === 'equality-deletes');
      const isLate = !budgetFiles.includes(task['data-file']['file-path']);
      assert.equal(equality.length, isLate ? 0 : 1);
    }
    const vectors = planned.tasks.flatMap((task) => task.deletes)
      .filter((item) => item['file-format'] === 'PUFFIN');
    assert.equal(vectors.length, 2);
    assert.deepEqual(await workerRows(planned.tasks, budgetSchema)
      .then((rows) => sortedRows(rows.map(budgetShape))),
    sortedRows(survivors.map(budgetShape)));
    const budgetClient = await (await catalog.openTable(budgets)).planFiles();
    assert.deepEqual(serverAttachments(planned.tasks),
      clientAttachments(budgetClient));
    assert.deepEqual(
      sortedRows((await lake.rows('SELECT k, team, cents FROM budgets', sql))),
      sortedRows(survivors.map(budgetShape)),
    );

    // Time travel to before the delete plans no delete files at all.
    const before = await planAll(lake, 'impressions',
      { 'snapshot-id': beforeDelete });
    assert.ok(before.tasks.every((task) => task.deletes.length === 0));
    snapshotAfter.deleted = afterDelete;
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('plan incremental append ranges like a CDC consumer', async () => {
    const failedBefore = failedRequests();
    const range = (start, end, extra = {}) => ({
      'start-snapshot-id': snapshotAfter[start] ?? start,
      'end-snapshot-id': snapshotAfter[end] ?? end,
      ...extra,
    });
    // The start snapshot is inclusive, as advertised in the config.
    const window = await planAll(lake, 'impressions', range(3, 9));
    assert.deepEqual(dataPaths(window.tasks), batchFiles.slice(3, 10).sort());
    const single = await planAll(lake, 'impressions', range(5, 5));
    assert.deepEqual(dataPaths(single.tasks), [batchFiles[5]]);
    // A range across the DELETE snapshot only returns appended files.
    const acrossDelete = await planAll(lake, 'impressions',
      range(2 * perDay, 'deleted'));
    assert.deepEqual(dataPaths(acrossDelete.tasks),
      batchFiles.slice(2 * perDay).sort());
    for (const task of acrossDelete.tasks) {
      assert.deepEqual(task.deletes, []);
    }
    const filtered = await planAll(lake, 'impressions', range(3, 9, {
      filter: { type: 'eq', term: 'region', value: 'apac' },
    }));
    for (const task of filtered.tasks) {
      assert.deepEqual(task['residual-filter'].left, ref('region'));
    }
    // Like Iceberg's incremental append scan, the tasks carry the rows as
    // they were appended: later deletes and updates are not applied.
    for (const task of [...window.tasks, ...filtered.tasks]) {
      assert.deepEqual(task.deletes, []);
    }
    assert.deepEqual(
      await worker(filtered.tasks, impressionSchema),
      oracle(appendedRows, (row) => row.region === 'apac' &&
        row.id >= ids(3 * rowsPerBatch) && row.id < ids(10 * rowsPerBatch)),
    );
    const viaClient = await catalog.planTableAppendScan(impressions, {
      fromSnapshotInclusive: snapshotAfter[3],
      toSnapshot: snapshotAfter[9],
    });
    assert.deepEqual(viaClient.tasks.map(({ file }) => file.path).sort(),
      batchFiles.slice(3, 10).sort());

    for (const body of [
      range(9, 3),
      { 'start-snapshot-id': branchHead, 'end-snapshot-id': snapshotAfter[9] },
      { 'start-snapshot-id': snapshotAfter[3] },
      { 'end-snapshot-id': snapshotAfter[3] },
      range(3, 9, { 'snapshot-id': snapshotAfter[5] }),
      range(42, 9),
    ]) {
      const response = await plan('impressions', body);
      assert.equal(response.status, 400, keyOf(body));
      assert.equal(response.body.error.type, 'BadRequestException');
    }
    assert.equal(failedRequests(), failedBefore);
  });

  await t.test('reject hostile plan requests with a 4xx and keep serving', async () => {
    const failedBefore = failedRequests();
    const raw = async (body, headers = {}) => {
      const response = await fetch(
        `${lake.base}/v1/namespaces/ads/tables/impressions/plan`,
        { method: 'POST', headers: lake.headers(undefined, headers), body });
      const text = await response.text();
      return { status: response.status, text };
    };
    const malformed = [
      '{"filter":',
      '[]',
      '',
      '"plan"',
      '{"filter":"x"}',
      '{"filter":{"type":"in","term":"id","values":5}}',
      '{"filter":{"type":"eq","term":"id","value":"abc"}}',
      '{"filter":{"type":"eq","term":"clicks","value":3000000000}}',
      '{"filter":{"type":"eq","term":"id","value":1.5}}',
      '{"filter":{"type":"is-nan","term":"id"}}',
      '{"filter":{"type":"lt","term":"id","value":null}}',
      '{"min-rows-requested":-1}',
    ];
    for (const body of malformed) {
      const response = await raw(body);
      assert.equal(response.status, 400, `${body} -> ${response.text}`);
    }
    // A 1,000-value IN list is fine; a body over the limit is refused.
    const wanted = Array.from({ length: 1_000 }, (_, index) =>
      ids(index * 7));
    const wantedSet = new Set(wanted);
    const large = await planAll(lake, 'impressions', {
      filter: { type: 'in', term: 'id', values: wanted },
    });
    const evolved = (await catalog.loadTableMetadata(impressions)).metadata;
    const currentSchema = evolved.schemas.find((schema) =>
      schema['schema-id'] === evolved['current-schema-id']);
    assert.deepEqual(await worker(large.tasks, currentSchema),
      oracle(mainRows, (row) => wantedSet.has(row.id)));
    const oversized = await raw(stringifyIcebergJson({
      filter: {
        type: 'in',
        term: 'id',
        values: Array.from({ length: 40_000 }, (_, index) => ids(index)),
      },
    }));
    assert.equal(oversized.status, 413);

    const missing = [
      await plan('nope', {}),
      await lake.rest('POST', '/v1/namespaces/nope/tables/impressions/plan',
        {}),
    ];
    for (const response of missing) {
      assert.equal(response.status, 404);
      assert.equal(response.body.error.type, 'NoSuchTableException');
    }
    assert.equal(failedRequests(), failedBefore);
    // Iceberg JSON spells it gt-eq; an unknown operator is not a crash.
    const unknown = await plan('impressions',
      { filter: { type: 'gte', term: 'id', value: 1 } });
    assert.ok([400, 406, 501].includes(unknown.status), `${unknown.status}`);
    assert.match(unknown.body.error.type,
      /^(BadRequest|UnsupportedOperation)Exception$/u);
    const healthy = await planAll(lake, 'impressions', {});
    assert.equal(healthy.tasks.length, batchFiles.length + 1);
  });

  await t.test(
    'answer malformed and deeply nested filters with 400 instead of 500',
    async () => {
      const failedBefore = failedRequests();
      let deep = { type: 'eq', term: 'region', value: 'apac' };
      for (let depth = 0; depth < 3_000; depth += 1) {
        deep = { type: 'not', child: deep };
      }
      const statuses = [];
      for (const filter of [
        { type: 'eq', term: 'nope', value: 1 },
        { type: 'eq', term: 'ID', value: 1 },
        { type: 'eq', term: 'id' },
        { type: 'in', term: 'id' },
        { type: 'eq', left: ref('id'), right: 3, extra: true },
        {
          type: 'eq',
          term: { type: 'transform', transform: 'day', term: 'nope' },
          value: '2026-11-02',
        },
        deep,
      ]) {
        const response = await plan('impressions', { filter });
        statuses.push([keyOf(filter).slice(0, 60), response.status,
          response.body.error?.type]);
      }
      assert.deepEqual(statuses, statuses.map(([filter]) =>
        [filter, 400, 'BadRequestException']));
      assert.equal(failedRequests(), failedBefore);
      assert.equal((await plan('impressions', {})).status, 200);
    },
  );

  await t.test('refuse non-JSON plan bodies with 415 like every other REST route', async () => {
    const send = async (path, body, contentType) => {
      const response = await fetch(`${lake.base}${path}`, {
        method: 'POST',
        headers: lake.headers(undefined, { 'content-type': contentType }),
        body,
      });
      await response.body?.cancel();
      return response.status;
    };
    // Control: a native REST route refuses a text/plain body.
    assert.equal(await send('/v1/namespaces', '{"namespace":["x"]}',
      'text/plain'), 415);
    const tables = '/v1/namespaces/ads/tables/impressions';
    const token = (await plan('impressions', { 'min-rows-requested': 0 }))
      .body['plan-tasks'][0];
    const observed = [
      await send(`${tables}/plan`, '{}', 'text/plain'),
      await send(`${tables}/plan`, '{}', 'application/x-www-form-urlencoded'),
      await send(`${tables}/tasks`, JSON.stringify({ 'plan-task': token }),
        'text/plain'),
    ];
    assert.deepEqual(observed, [415, 415, 415]);
  });

  await t.test('agree with client planning and leave no plan behind', async () => {
    const evolved = (await catalog.loadTableMetadata(impressions)).metadata;
    const currentSchema = evolved.schemas.find((schema) =>
      schema['schema-id'] === evolved['current-schema-id']);
    const server = await planAll(lake, 'impressions', {});
    const expected = oracle(mainRows);
    assert.deepEqual(await worker(server.tasks, currentSchema), expected);
    for (const planning of ['server', 'client']) {
      const rows = await collect(catalog.scan(impressions, { planning }));
      assert.deepEqual(sortedRows(rows.map(impressionShape)), expected,
        planning);
    }
    const [[count]] = await lake.rows('SELECT COUNT(*) FROM impressions',
      sql);
    assert.equal(count, BigInt(expected.length));

    // A LIMIT query stops early; the client cancels the rest of its plan.
    const plansBefore = store.plans.size;
    const deletedBefore = store.deleted.length;
    const limited = await collect(catalog.scan(impressions,
      { planning: 'server', limit: 10 }));
    assert.equal(limited.length, 10);
    assert.equal(store.plans.size, plansBefore);
    assert.equal(store.deleted.length, deletedBefore + 1);

    const health = await fetch(`${lake.base}/health`);
    assert.equal(health.status, 200);
    await health.body?.cancel();
    assert.equal(lake.server.getMetrics().activeRequests, 0);
    lake.assertNoServerErrors();
  });
});
