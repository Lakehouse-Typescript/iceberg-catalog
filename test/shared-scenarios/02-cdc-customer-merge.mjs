// Workflow 02: change data capture into a customer dimension.
//
// An OLTP database emits a changelog (insert, update, delete) with log
// sequence numbers. Each micro-batch lands in an append-only CDC table via the
// TypeScript client. A SQL MERGE then collapses each key to its latest change
// and upserts the dimension. The applied position is stored as a table
// property watermark so the job is restartable. After every batch the
// dimension must equal the source system's state, and every historical
// snapshot must still reproduce the state as of that batch.
import assert from 'node:assert/strict';
import {
  collect,
  money,
  seededRandom,
  sqlTimestamp,
} from '../workflows/lakehouse.mjs';

const firstNames = [
  'User01', 'User14', 'Linus', 'Zoë', 'José', 'Łukasz', 'Mei', 'Aarav',
  'Fatima', 'Olu', 'Søren', 'Chloé', 'Yuki', 'Nikolai', 'Amara', 'Diego',
];
const lastNames = [
  'Lovelace', 'Hopper', 'Torvalds', 'Nguyễn', 'García', 'Kowalski',
  'Okafor', 'Müller', 'Tanaka', 'Haddad', 'Silva', 'O\'Brien',
];
const tiers = ['bronze', 'silver', 'gold', 'platinum'];
const countries = ['US', 'CA', 'MX', 'BR', 'GB', 'DE', 'FR', 'PL', 'NG',
  'IN', 'JP', 'AU'];
const batchCount = 5;

const cdcSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'lsn', required: true, type: 'long' },
    { id: 2, name: 'op', required: true, type: 'string' },
    { id: 3, name: 'customer_id', required: true, type: 'long' },
    { id: 4, name: 'email', required: false, type: 'string' },
    { id: 5, name: 'full_name', required: false, type: 'string' },
    { id: 6, name: 'tier', required: false, type: 'string' },
    { id: 7, name: 'country', required: false, type: 'string' },
    { id: 8, name: 'lifetime_value', required: false, type: 'decimal(12,2)' },
    { id: 9, name: 'changed_at', required: true, type: 'timestamptz' },
    { id: 10, name: 'batch_id', required: true, type: 'int' },
  ],
};

/**
 * Simulates the source database. Each batch mixes plain updates, inserts,
 * deletes, and keys that change more than once inside one batch: insert
 * then update, update then delete, and delete then re-insert.
 */
function generateChangelog() {
  const random = seededRandom(424242);
  const live = new Map();
  const deleted = [];
  const states = [];
  const batches = [];
  let lsn = 1_000n;
  let nextCustomer = 1n;

  const image = (customerId, previous) => {
    const first = random.pick(firstNames);
    const last = random.pick(lastNames);
    return {
      email: `${first}.${last}.${customerId}@example.com`
        .toLowerCase().replaceAll('\'', ''),
      fullName: `${first} ${last}`,
      tier: random.pick(tiers),
      country: random.pick(countries),
      // Lifetime value only grows, so every update changes the row.
      cents: (previous?.cents ?? 0n) + BigInt(random.integer(100, 90_000)),
    };
  };

  for (let batch = 0; batch < batchCount; batch += 1) {
    const events = [];
    const emit = (op, customerId, values) => {
      lsn += 1n;
      events.push({ lsn, op, customerId, values, batch });
      if (op === 'D') {
        live.delete(customerId);
        deleted.push(customerId);
      } else {
        live.set(customerId, { ...values, lsn });
      }
    };
    const insertNew = () => {
      const customerId = nextCustomer;
      nextCustomer += 1n;
      emit('I', customerId, image(customerId));
      return customerId;
    };
    const pickLive = () => random.pick([...live.keys()]);
    const update = (customerId) =>
      emit('U', customerId, image(customerId, live.get(customerId)));

    if (batch === 0) {
      for (let index = 0; index < 1_200; index += 1) {
        insertNew();
      }
    } else {
      for (let index = 0; index < 320; index += 1) {
        const roll = random.next();
        if (roll < 0.55) {
          update(pickLive());
        } else if (roll < 0.75) {
          insertNew();
        } else if (roll < 0.9) {
          emit('D', pickLive(), undefined);
        } else if (roll < 0.94) {
          update(insertNew());
        } else if (roll < 0.97) {
          const customerId = pickLive();
          update(customerId);
          emit('D', customerId, undefined);
        } else if (deleted.length > 0) {
          const candidates = deleted.filter((id) => !live.has(id));
          if (candidates.length > 0) {
            const customerId = random.pick(candidates);
            emit('I', customerId, image(customerId));
          }
        }
      }
    }
    batches.push(events);
    states.push(new Map(live));
  }
  return { batches, states };
}

function landingRow(event) {
  const { values } = event;
  return {
    lsn: event.lsn,
    op: event.op,
    customer_id: event.customerId,
    email: values?.email ?? null,
    full_name: values?.fullName ?? null,
    tier: values?.tier ?? null,
    country: values?.country ?? null,
    lifetime_value: values ? money(values.cents) : null,
    changed_at: new Date(Date.UTC(2026, 10, 1 + event.batch) +
      Number(event.lsn % 86_400n) * 1_000),
    batch_id: event.batch,
  };
}

function expectedRows(state) {
  return [...state.entries()]
    .sort(([left], [right]) => Number(left - right))
    .map(([customerId, row]) => [
      customerId,
      row.email,
      row.fullName,
      row.tier,
      row.country,
      money(row.cents),
      row.lsn,
    ]);
}

const mergeQuery = `
  MERGE INTO customers t
  USING (
    SELECT lsn, op, customer_id, email, full_name, tier, country,
           lifetime_value, changed_at
    FROM (
      SELECT *, ROW_NUMBER() OVER (
        PARTITION BY customer_id ORDER BY lsn DESC
      ) AS position
      FROM customers_cdc
      WHERE lsn > $1
    ) ranked
    WHERE position = 1
  ) s
  ON t.customer_id = s.customer_id
  WHEN MATCHED AND s.op = 'D' THEN DELETE
  WHEN MATCHED THEN UPDATE SET
    email = s.email, full_name = s.full_name, tier = s.tier,
    country = s.country, lifetime_value = s.lifetime_value,
    updated_at = s.changed_at, source_lsn = s.lsn
  WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
    (customer_id, email, full_name, tier, country, lifetime_value,
     updated_at, source_lsn)
  VALUES
    (s.customer_id, s.email, s.full_name, s.tier, s.country,
     s.lifetime_value, s.changed_at, s.lsn)`;

const dimensionQuery =
  'SELECT customer_id, email, full_name, tier, country, lifetime_value, ' +
  'source_lsn FROM customers';

export async function runCdcCustomerMerge(t, {
  startLakehouse,
  reference = false,
}) {
  const lake = await startLakehouse(t, reference
    ? {}
    : { sql: { writeEnabled: true } });
  const catalog = await lake.connect();
  const { batches, states } = generateChangelog();
  const landing = { namespace: ['crm'], name: 'customers_cdc' };
  const dimension = { namespace: ['crm'], name: 'customers' };
  const sql = { namespace: ['crm'] };
  const landingSnapshots = [];
  const dimensionSnapshots = [];

  await t.test('create the landing and dimension tables', async () => {
    await catalog.createNamespace(['crm'], { owner: 'customer-platform' });
    await catalog.createTable(landing, cdcSchema, { formatVersion: 2 });
    await lake.execute(
      'CREATE TABLE customers (customer_id BIGINT NOT NULL, email STRING, ' +
        'full_name STRING, tier STRING, country STRING, ' +
        'lifetime_value DECIMAL(12,2), updated_at TIMESTAMP_LTZ, ' +
        'source_lsn BIGINT)',
      sql,
    );
    await lake.execute(
      'ALTER TABLE customers SET IDENTIFIER FIELDS customer_id',
      sql,
    );
    await lake.execute(
      "ALTER TABLE customers SET TBLPROPERTIES ('cdc.watermark-lsn' = '0')",
      sql,
    );
    const { metadata } = await catalog.loadTableMetadata(dimension);
    const schema = metadata.schemas.find((candidate) =>
      candidate['schema-id'] === metadata['current-schema-id']);
    assert.deepEqual(schema['identifier-field-ids'], [1]);
  });

  for (const [batch, events] of batches.entries()) {
    const title = `apply CDC batch ${batch} (${events.length} changes)`;
    await t.test(title, async () => {
      const landed = await catalog.append(landing, events.map(landingRow));
      const landedSnapshot = landed.metadata['current-snapshot-id'];

      // The incremental reader sees exactly the rows of this batch.
      const appended = await collect(catalog.scanAppends(landing, {
        ...(landingSnapshots.length > 0 && {
          fromSnapshotExclusive: landingSnapshots.at(-1),
        }),
        toSnapshot: landedSnapshot,
        columns: ['lsn'],
      }));
      assert.deepEqual(
        appended.map((row) => row.lsn).sort((left, right) =>
          Number(left - right)),
        events.map(({ lsn }) => lsn),
      );
      landingSnapshots.push(landedSnapshot);

      const { metadata } = await catalog.loadTableMetadata(dimension);
      const watermark = BigInt(metadata.properties['cdc.watermark-lsn']);
      assert.equal(
        watermark,
        batch === 0 ? 0n : batches[batch - 1].at(-1).lsn,
      );

      if (batch === 1) {
        // Guardrail: a source with repeated keys must not touch the table.
        const before = metadata['current-snapshot-id'];
        const failure = await lake.sqlFailure(
          'MERGE INTO customers t USING (SELECT customer_id, email FROM ' +
            'customers_cdc WHERE batch_id = 1) s ' +
            'ON t.customer_id = s.customer_id ' +
            'WHEN MATCHED THEN UPDATE SET email = s.email',
          { ...sql, mode: 'execute' },
        );
        assert.ok(failure.status >= 400 && failure.status < 500,
          JSON.stringify(failure));
        const after = await catalog.loadTableMetadata(dimension);
        assert.equal(after.metadata['current-snapshot-id'], before);
      }

      await lake.execute(mergeQuery, { ...sql, parameters: [watermark] });
      await lake.execute(
        'ALTER TABLE customers SET TBLPROPERTIES ' +
          `('cdc.watermark-lsn' = '${events.at(-1).lsn}')`,
        sql,
      );
      const rows = await lake.rows(`${dimensionQuery} ORDER BY customer_id`,
        sql);
      assert.deepEqual(rows, expectedRows(states[batch]));
      // Property updates do not create snapshots, so the current snapshot is
      // the one the MERGE committed.
      const merged = await catalog.loadTableMetadata(dimension);
      const snapshotId = merged.metadata['current-snapshot-id'];
      assert.notEqual(snapshotId, dimensionSnapshots.at(-1));
      dimensionSnapshots.push(snapshotId);
    });
  }

  await t.test('replay any batch boundary with VERSION AS OF', async () => {
    for (const [batch, snapshotId] of dimensionSnapshots.entries()) {
      const rows = await lake.rows(
        `${dimensionQuery} VERSION AS OF $1 ORDER BY customer_id`,
        { ...sql, parameters: [snapshotId] },
      );
      assert.deepEqual(rows, expectedRows(states[batch]), `batch ${batch}`);
    }
  });

  const commitTime = async (snapshotId) => {
    const history = await lake.rows(
      `SELECT snapshot_id, made_current_at FROM ` +
        `${reference ? 'crm.' : ''}customers.history`,
      sql,
    );
    const entry = history.find(([candidate]) => candidate === snapshotId);
    assert.ok(entry, 'expected the batch snapshot in table history');
    return entry[1];
  };

  await t.test('replay a batch boundary with TIMESTAMP AS OF', async () => {
    // The history value is an instant in UTC; clients send it with a zone.
    const madeCurrentAt = await commitTime(dimensionSnapshots[2]);
    const rows = await lake.rows(
      `${dimensionQuery} TIMESTAMP AS OF $1 ORDER BY customer_id`,
      { ...sql, parameters: [sqlTimestamp(reference
        ? `${madeCurrentAt}Z`
        : madeCurrentAt)] },
    );
    assert.deepEqual(rows, expectedRows(states[2]));
  });

  await t.test(
    'send a timestamptz value from a SQL result back as a parameter',
    reference ? {
      skip: 'The parameter codec belongs to the SQL shim, not to Spark',
    } : {},
    async () => {
      const response = await lake.sqlRequest(
        'SELECT made_current_at FROM customers.history ' +
          'ORDER BY made_current_at',
        sql,
      );
      const [[wireValue]] = (await response.json()).rows;
      const rows = await lake.rows(
        `${dimensionQuery} TIMESTAMP AS OF $1 ORDER BY customer_id`,
        { ...sql, parameters: [wireValue] },
      );
      assert.deepEqual(rows, expectedRows(states[0]));
    },
  );

  await t.test('derive per-batch change counts with the TypeScript changelog', async () => {
    const counts = { INSERT: 0, DELETE: 0, UPDATE_AFTER: 0 };
    for await (const change of catalog.scanChanges(dimension, {
      fromSnapshotExclusive: dimensionSnapshots[2],
      toSnapshot: dimensionSnapshots[3],
      computeUpdates: true,
      identifierColumns: ['customer_id'],
    })) {
      if (change.type in counts) {
        counts[change.type] += 1;
      }
    }
    const before = states[2];
    const after = states[3];
    const expected = { INSERT: 0, DELETE: 0, UPDATE_AFTER: 0 };
    for (const [customerId, row] of after) {
      if (!before.has(customerId)) {
        expected.INSERT += 1;
      } else if (before.get(customerId).lsn !== row.lsn) {
        expected.UPDATE_AFTER += 1;
      }
    }
    for (const customerId of before.keys()) {
      if (!after.has(customerId)) {
        expected.DELETE += 1;
      }
    }
    assert.deepEqual(counts, expected);
  });

  await t.test('report the dimension for a segmentation dashboard', async () => {
    const tiersReport = await lake.rows(
      'SELECT tier, COUNT(*), SUM(lifetime_value) FROM customers ' +
        'GROUP BY tier ORDER BY tier',
      sql,
    );
    const finalState = states.at(-1);
    const expected = new Map();
    for (const row of finalState.values()) {
      const group = expected.get(row.tier) ?? { count: 0n, cents: 0n };
      group.count += 1n;
      group.cents += row.cents;
      expected.set(row.tier, group);
    }
    assert.deepEqual(
      tiersReport,
      [...expected.entries()]
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([tier, group]) => [tier, group.count, money(group.cents)]),
    );
    const [[unicode]] = await lake.rows(
      "SELECT COUNT(*) FROM customers WHERE full_name LIKE '%ễ%' OR " +
        "full_name LIKE 'Zoë%' OR full_name LIKE '%Ł%'",
      sql,
    );
    const expectedUnicode = [...finalState.values()].filter(({ fullName }) =>
      fullName.includes('ễ') || fullName.startsWith('Zoë') ||
      fullName.includes('Ł')).length;
    assert.equal(unicode, BigInt(expectedUnicode));
    lake.assertNoServerErrors();
  });

  await t.test(
    'read inserts and deletes between batches with TABLE_CHANGES',
    async () => {
      if (!reference) {
        const rows = await lake.rows(
          'SELECT _change_type, COUNT(*) FROM ' +
            'TABLE_CHANGES(customers, $1, $2) ' +
            'GROUP BY _change_type ORDER BY _change_type',
          {
            ...sql,
            parameters: [dimensionSnapshots[2], dimensionSnapshots[3]],
          },
        );
        assert.ok(rows.length > 0);
        return;
      }
      const before = states[2];
      const after = states[3];
      const expected = new Map();
      const bump = (type) =>
        expected.set(type, (expected.get(type) ?? 0n) + 1n);
      for (const [customerId, row] of after) {
        if (!before.has(customerId)) {
          bump('INSERT');
        } else if (before.get(customerId).lsn !== row.lsn) {
          bump('UPDATE_AFTER');
          bump('UPDATE_BEFORE');
        }
      }
      for (const customerId of before.keys()) {
        if (!after.has(customerId)) {
          bump('DELETE');
        }
      }
      const rows = await lake.rows(
        'SELECT _change_type, COUNT(*) FROM customer_changes ' +
          'GROUP BY _change_type ORDER BY _change_type',
        {
          ...sql,
          setup: [
            "CALL system.create_changelog_view(table => 'crm.customers', " +
              "options => map('start-snapshot-id', '" +
              `${dimensionSnapshots[2]}', 'end-snapshot-id', ` +
              `'${dimensionSnapshots[3]}'), ` +
              "changelog_view => 'customer_changes', " +
              'compute_updates => true, ' +
              "identifier_columns => array('customer_id'))",
          ],
        },
      );
      assert.deepEqual(
        rows,
        [...expected.entries()].sort(([left], [right]) =>
          left.localeCompare(right)),
      );
    },
  );
}
