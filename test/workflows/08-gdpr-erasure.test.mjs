// Workflow 08: a GDPR right-to-be-forgotten request.
//
// A customer asks to be erased. Their e-mail address is denormalized into
// three tables: the CRM `users` table, the day-partitioned clickstream
// `events` table, and a `user_activity` mart built with CREATE TABLE AS
// SELECT. The privacy job erases the subject with three different tools
// (SQL DELETE, the TypeScript `deleteWhere`, and a merge-on-read equality
// delete), proves that current reads no longer return the subject, and then
// proves the part most pipelines forget: old snapshots, an audit tag, and
// equality-deleted data files still hold the bytes until compaction,
// snapshot expiration, and orphan cleanup run. The final check greps every
// file under each table root for the subject's address.
import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import {
  collect,
  epochDay,
  seededRandom,
  sqlTimestamp,
  startLakehouse,
} from './lakehouse.mjs';

const subjectId = 4_242n;
// Sorts first, so it becomes the lower bound in column metrics as well.
const subjectEmail = 'aaaa.erasure.subject@example.org';
// Default Iceberg string metrics keep a 16 character prefix.
const subjectPrefix = subjectEmail.slice(0, 16);
const unknownId = 999_999n;
const firstDay = epochDay('2026-11-20');
const dayCount = 10;
const uncompressed = { 'write.parquet.compression-codec': 'uncompressed' };
const countries = ['DE', 'FR', 'NL', 'PL', 'SE', 'ES', 'IT'];
const eventTypes = ['page_view', 'add_to_cart', 'checkout', 'login'];

const userSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'user_id', required: true, type: 'long' },
    { id: 2, name: 'email', required: true, type: 'string' },
    { id: 3, name: 'full_name', required: true, type: 'string' },
    { id: 4, name: 'country', required: true, type: 'string' },
    { id: 5, name: 'marketing_opt_in', required: true, type: 'boolean' },
  ],
};

const eventSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'event_id', required: true, type: 'long' },
    { id: 2, name: 'user_id', required: true, type: 'long' },
    { id: 3, name: 'email', required: true, type: 'string' },
    { id: 4, name: 'event_type', required: true, type: 'string' },
    { id: 5, name: 'event_ts', required: true, type: 'timestamptz' },
  ],
};

function generate() {
  const random = seededRandom(20261120);
  const users = [];
  for (let index = 0; index < 400; index += 1) {
    const userId = BigInt(1_000 + index * 7);
    users.push({
      user_id: userId,
      email: `user${userId}@mail.example.net`,
      full_name: `Customer ${userId}`,
      country: random.pick(countries),
      marketing_opt_in: random.chance(0.4),
    });
  }
  users.splice(137, 0, {
    user_id: subjectId,
    email: subjectEmail,
    full_name: 'Erasure Subject',
    country: 'DE',
    marketing_opt_in: true,
  });
  const events = [];
  for (let index = 0; index < 4_000; index += 1) {
    // The subject is a heavy user, active on every day of the window.
    const user = index % 25 === 0
      ? users[137]
      : random.pick(users);
    const day = firstDay + (index % 25 === 0
      ? (index / 25) % dayCount
      : random.integer(0, dayCount - 1));
    events.push({
      event_id: BigInt(index + 1),
      user_id: user.user_id,
      email: user.email,
      event_type: random.pick(eventTypes),
      event_ts: new Date(day * 86_400_000 + random.integer(0, 86_399) * 1e3),
    });
  }
  return { users, events };
}

async function filesUnder(directory) {
  const files = [];
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {
      files.push(...await filesUnder(path));
    } else {
      files.push(path);
    }
  }
  return files;
}

/** Returns table-relative paths of files whose raw bytes contain `text`. */
async function filesContaining(location, text) {
  const root = fileURLToPath(location);
  const needle = Buffer.from(text);
  const hits = [];
  for (const file of await filesUnder(root)) {
    if ((await readFile(file)).includes(needle)) {
      hits.push(file.slice(root.length + 1));
    }
  }
  return hits.sort();
}

test('08 GDPR erasure across tables, snapshots, tags, and storage', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const data = generate();
  const sql = { namespace: ['crm'] };
  const users = { namespace: ['crm'], name: 'users' };
  const events = { namespace: ['crm'], name: 'events' };
  const activity = { namespace: ['crm'], name: 'user_activity' };
  const tables = [users, events, activity];
  const locations = new Map();
  const subjectEvents = data.events.filter(({ user_id: userId }) =>
    userId === subjectId);
  let beforeErasure;

  const subjectCounts = async (suffix = '', parameters = []) => {
    const counts = [];
    for (const { name } of tables) {
      const [[count]] = await lake.rows(
        `SELECT COUNT(*) FROM ${name}${suffix} WHERE user_id = $1`,
        { ...sql, parameters: [subjectId, ...parameters] },
      );
      counts.push(count);
    }
    return counts;
  };

  const leaks = async (text) => {
    const result = {};
    for (const { name } of tables) {
      const hits = await filesContaining(locations.get(name), text);
      if (hits.length > 0) {
        result[name] = hits;
      }
    }
    return result;
  };

  await t.test('load the CRM, clickstream, and activity mart', async () => {
    await catalog.createNamespace(['crm'], {
      owner: 'customer-data-platform',
      'pii-classification': 'restricted',
    });
    await catalog.createTable(users, userSchema, {
      formatVersion: 2,
      properties: uncompressed,
    });
    await catalog.createTable(events, eventSchema, {
      formatVersion: 2,
      partitionSpec: {
        'spec-id': 0,
        fields: [{
          'source-id': 5,
          'field-id': 1000,
          name: 'event_day',
          transform: 'day',
        }],
      },
      properties: uncompressed,
    });
    // Three loads, so the subject lives in several files and snapshots.
    for (let batch = 0; batch < 3; batch += 1) {
      await catalog.append(users, data.users.filter((_, index) =>
        index % 3 === batch));
      await catalog.append(events, data.events.filter((_, index) =>
        index % 3 === batch));
    }
    const created = await lake.execute(
      'CREATE TABLE crm.user_activity TBLPROPERTIES ' +
        "('write.parquet.compression-codec' = 'uncompressed') AS " +
        'SELECT u.user_id, u.email, u.country, COUNT(*) AS events, ' +
        'MAX(e.event_ts) AS last_seen ' +
        'FROM crm.users u JOIN crm.events e ON u.user_id = e.user_id ' +
        'GROUP BY u.user_id, u.email, u.country',
      sql,
    );
    const active = new Set(data.events.map(({ user_id: userId }) =>
      userId));
    assert.equal(created.rowsWritten, BigInt(active.size));
    for (const table of tables) {
      const { metadata } = await catalog.loadTableMetadata(table);
      assert.equal(metadata['format-version'], 2);
      locations.set(table.name, metadata.location);
    }
    assert.deepEqual(await subjectCounts(), [
      1n, BigInt(subjectEvents.length), 1n,
    ]);
  });

  await t.test('find the subject on disk before erasure (control)', async () => {
    // Without this control, a passing "no leaks" check could just mean the
    // bytes were compressed beyond recognition.
    const found = await leaks(subjectEmail);
    assert.deepEqual(Object.keys(found).sort(),
      ['events', 'user_activity', 'users']);
    assert.ok(found.events.length >= 3,
      'the subject spans several event partitions');
  });

  await t.test('pin a quarterly audit tag that still holds the subject', async () => {
    const { metadata } = await catalog.loadTableMetadata(users);
    beforeErasure = metadata['current-snapshot-id'];
    await lake.execute('ALTER TABLE users CREATE TAG q4_audit', sql);
    const refs = await lake.rows(
      'SELECT name, type, snapshot_id FROM users.refs ORDER BY name',
      sql,
    );
    assert.deepEqual(refs, [
      ['main', 'BRANCH', beforeErasure],
      ['q4_audit', 'TAG', beforeErasure],
    ]);
  });

  await t.test('erase the subject with SQL, deleteWhere, and deleteEqual', async () => {
    await lake.execute('DELETE FROM users WHERE user_id = $1', {
      ...sql,
      parameters: [subjectId],
    });
    await catalog.deleteWhere(events, {
      column: 'user_id',
      op: 'eq',
      value: subjectId,
    });
    const merged = await catalog.deleteEqual(activity, ['user_id'], [
      { user_id: subjectId },
    ]);
    const summary = merged.metadata.snapshots.at(-1).summary;
    assert.equal(summary.operation, 'delete');
    assert.equal(summary['added-equality-deletes'], '1');

    assert.deepEqual(await subjectCounts(), [0n, 0n, 0n]);
    const [[userRows]] = await lake.rows('SELECT COUNT(*) FROM users', sql);
    assert.equal(userRows, BigInt(data.users.length - 1));
    const [[eventRows]] = await lake.rows('SELECT COUNT(*) FROM events',
      sql);
    assert.equal(eventRows,
      BigInt(data.events.length - subjectEvents.length));
    assert.equal(await catalog.countRows(activity),
      BigInt(new Set(data.events.map(({ user_id: userId }) => userId))
        .size - 1));
    const scanned = await collect(catalog.scan(events, {
      columns: ['event_id'],
      where: { column: 'email', op: 'eq', value: subjectEmail },
    }));
    assert.deepEqual(scanned, []);
  });

  await t.test('treat an erasure request for an unknown user as a no-op', async () => {
    const before = await catalog.loadTableMetadata(users);
    await lake.execute('DELETE FROM users WHERE user_id = $1', {
      ...sql,
      parameters: [unknownId],
    });
    const afterSql = await catalog.loadTableMetadata(users);
    assert.equal(afterSql.metadataLocation, before.metadataLocation,
      'a DELETE that matches nothing must not commit');
    const eventsBefore = await catalog.loadTableMetadata(events);
    const afterWhere = await catalog.deleteWhere(events, {
      column: 'user_id',
      op: 'eq',
      value: unknownId,
    });
    assert.equal(afterWhere.metadata['current-snapshot-id'],
      eventsBefore.metadata['current-snapshot-id']);
  });

  await t.test('prove time travel and the tag still expose the subject', async () => {
    // Erasure is not complete while history can reproduce the record.
    assert.deepEqual(
      await lake.rows(
        'SELECT email FROM users VERSION AS OF $2 WHERE user_id = $1',
        { ...sql, parameters: [subjectId, beforeErasure] },
      ),
      [[subjectEmail]],
    );
    assert.deepEqual(
      await lake.rows(
        "SELECT email FROM users VERSION AS OF 'q4_audit' " +
          'WHERE user_id = $1',
        { ...sql, parameters: [subjectId] },
      ),
      [[subjectEmail]],
    );
    // The equality delete only hides the row; its data file still has it.
    const found = await leaks(subjectEmail);
    assert.ok(found.user_activity?.some((path) =>
      path.startsWith('data/') && !path.endsWith('-eq.parquet')));
  });

  await t.test('compact the mart so the equality delete is applied', async () => {
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'crm.user_activity', " +
        'rewrite_all => TRUE)',
      sql,
    );
    const files = await lake.rows(
      'SELECT content, record_count FROM user_activity.files',
      sql,
    );
    assert.ok(files.every(([content]) => content === 0),
      `delete files must be gone after compaction: ${files}`);
    assert.deepEqual(await subjectCounts(), [0n, 0n, 0n]);
  });

  const expireAll = async () => {
    const now = sqlTimestamp(new Date(Date.now() + 1_000).toISOString());
    for (const { name } of tables) {
      await lake.execute(
        `CALL system.expire_snapshots(table => 'crm.${name}', ` +
          "older_than => $1, retain_last => 1, cleanup_level => 'none')",
        { ...sql, parameters: [now] },
      );
    }
    // Orphan cleanup only accepts cutoffs in the past.
    await new Promise((resolve) => setTimeout(resolve, 20));
    const removed = {};
    for (const table of tables) {
      const result = await catalog.removeOrphanFiles(table, {
        olderThan: Date.now(),
        dryRun: false,
        trustedLocation: locations.get(table.name),
      });
      assert.deepEqual(result.skipped, []);
      removed[table.name] = result.deleted.length;
    }
    return removed;
  };

  await t.test('show that the audit tag keeps the subject alive', async () => {
    await expireAll();
    const found = await leaks(subjectEmail);
    assert.deepEqual(Object.keys(found), ['users'],
      'only the tagged users snapshot may still hold the subject');
    assert.deepEqual(
      await lake.rows(
        "SELECT COUNT(*) FROM users VERSION AS OF 'q4_audit' " +
          'WHERE user_id = $1',
        { ...sql, parameters: [subjectId] },
      ),
      [[1n]],
    );
  });

  await t.test('drop the tag, expire, and remove orphaned files', async () => {
    await catalog.removeRef(users, 'q4_audit');
    const removed = await expireAll();
    assert.ok(removed.users > 0, 'the tagged files become orphans');
    const expired = await lake.sqlFailure(
      'SELECT COUNT(*) FROM users VERSION AS OF $1',
      { ...sql, parameters: [beforeErasure] },
    );
    assert.equal(expired.status, 404);
    assert.equal(expired.error.type, 'NoSuchSnapshotException');
  });

  await t.test('grep every table root for the erased address', async () => {
    assert.deepEqual(await leaks(subjectEmail), {});
    assert.deepEqual(await leaks(subjectPrefix), {},
      'truncated column bounds in manifests must not leak either');
    // The other customers are untouched by the cleanup.
    const [[userRows, optedIn]] = await lake.rows(
      'SELECT COUNT(*), COUNT_IF(marketing_opt_in) FROM users',
      sql,
    );
    const survivors = data.users.filter(({ user_id: userId }) =>
      userId !== subjectId);
    assert.equal(userRows, BigInt(survivors.length));
    assert.equal(optedIn, BigInt(survivors.filter((user) =>
      user.marketing_opt_in).length));
    const byType = await lake.rows(
      'SELECT event_type, COUNT(*) FROM events GROUP BY event_type ' +
        'ORDER BY event_type',
      sql,
    );
    const expected = new Map();
    for (const event of data.events) {
      if (event.user_id !== subjectId) {
        expected.set(event.event_type,
          (expected.get(event.event_type) ?? 0n) + 1n);
      }
    }
    assert.deepEqual(byType, [...expected.entries()].sort(([left], [right]) =>
      left.localeCompare(right)));
    lake.assertNoServerErrors();
  });
});
