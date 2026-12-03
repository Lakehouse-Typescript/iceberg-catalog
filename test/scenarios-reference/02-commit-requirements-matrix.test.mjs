// Reference port of test/scenarios/02-commit-requirements-matrix.test.mjs:
// the same commit-requirement matrix against Apache Polaris (Iceberg Java
// UpdateRequirement/TableMetadata validation), with Spark SQL for reads.
//
// What differs from the original:
// - REST paths get the Polaris catalog prefix from the harness; SQL runs on
//   Spark, so `VERSION AS OF` and metadata tables use Spark names
//   (`promo.<table>.history`).
// - Error `type` names are implementation-defined (the REST spec's
//   ErrorModel does not fix them): Polaris reports request-parsing errors
//   as `WebApplicationException`, so malformed requests are checked by
//   status only.
// - Malformed requests that Polaris does not answer with 400 (and unknown
//   default spec/sort order IDs, which it answers with 500) are split into
//   their own subtests with Java-trio bug markers; the original's
//   no-side-effect assertions stay in the main subtests.
// - Polaris does not evaluate assert-create inside a multi-table
//   transaction at all, so that step is a separate UNSUPPORTED subtest.
// - A duplicate `add-schema` of a schema identical to an existing one is a
//   no-op in Iceberg Java (schema IDs are reassigned and identical schemas
//   reused), so that case accepts "200 without a new metadata file" as
//   well as a 4xx: the oracle is "no side effects".
//
// Original description: a "promoter" service speaks raw Iceberg REST,
// guards every change with commit requirements, and promotes three tables
// (orders, payments, refunds) from their `staging` branches to `main` in
// one multi-table transaction. Each requirement type is driven in a
// passing and a failing form; a failing requirement must answer 409 and
// leave the metadata file untouched, malformed requirements must be
// rejected with 400, a stale requirement on one table must block the whole
// promotion, and duplicate, contradictory, "last added" (-1), and empty
// update lists must behave exactly as the REST protocol describes.
import assert from 'node:assert/strict';
import test from 'node:test';
import { stringifyIcebergJson } from 'iceberg-typescript';
import {
  money,
  namespacePath,
  referenceSkip,
  seededRandom,
  startReferenceLakehouse,
  units,
} from './reference-lakehouse.mjs';

const promo = ['promo'];
const sql = { namespace: promo };
const regions = ['emea', 'amer', 'apac'];
const tableNames = ['orders', 'payments', 'refunds'];
const ids = Object.fromEntries(tableNames.map((name) =>
  [name, { namespace: promo, name }]));
const tablePath = (name) =>
  `/v1/namespaces/${namespacePath(promo)}/tables/${name}`;

const ledgerSchema = (key) => ({
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: key, required: true, type: 'long' },
    { id: 2, name: 'region', required: true, type: 'string' },
    { id: 3, name: 'amount', required: true, type: 'decimal(12,2)' },
  ],
});
const keys = { orders: 'order_id', payments: 'payment_id',
  refunds: 'refund_id' };

/** Deterministic batches with an exact cents total per table and ref. */
function makeBatch(random, name, firstId, count) {
  return Array.from({ length: count }, (_, index) => ({
    [keys[name]]: BigInt(firstId + index),
    region: random.pick(regions),
    cents: BigInt(random.integer(-5_000, 900_000)),
  }));
}
const toRow = (name) => (row) => ({
  [keys[name]]: row[keys[name]],
  region: row.region,
  amount: money(row.cents),
});
/** Renders a REST body (which may hold bigints) for assertion messages. */
const show = (value) =>
  value === undefined ? 'undefined' : stringifyIcebergJson(value);
const totals = (rows) => [
  BigInt(rows.length),
  rows.length === 0
    ? null
    : money(rows.reduce((sum, row) => sum + row.cents, 0n)),
];

test('02 reference: commit requirements matrix and atomic branch promotion', {
  skip: referenceSkip,
}, async (t) => {
  const lake = await startReferenceLakehouse(t);
  const catalog = await lake.connect();
  const random = seededRandom(20261202);
  // Oracle: rows on main and on staging for each table.
  const mainRows = { orders: [], payments: [], refunds: [] };
  const stagingRows = { orders: [], payments: [], refunds: [] };
  let nextId = 1;

  const load = async (name) => {
    const response = await lake.rest('GET', tablePath(name));
    assert.equal(response.status, 200, show(response.body));
    return response.body;
  };
  const commit = (name, requirements, updates) =>
    lake.rest('POST', tablePath(name), { requirements, updates });
  const transaction = (changes) => lake.rest('POST',
    '/v1/transactions/commit', { 'table-changes': changes });
  /** Asserts a rejected commit changed nothing at all. */
  const assertUntouched = async (name, before, response, status) => {
    assert.equal(response.status, status, show(response.body));
    const after = await load(name);
    assert.equal(after['metadata-location'], before['metadata-location']);
    assert.deepEqual(after.metadata, before.metadata);
  };
  const countAndSum = async (name, ref = 'main') => {
    const version = ref === 'main' ? '' : ` VERSION AS OF '${ref}'`;
    const [[count, sum]] = await lake.rows(
      `SELECT COUNT(*), SUM(amount) FROM ${name}${version}`, sql);
    return [count, sum];
  };
  const poisonedTransaction = () => transaction([
    { identifier: ids.orders, requirements: [],
      updates: [{ action: 'set-properties', updates: { bad: '1' } }] },
    { identifier: ids.payments, requirements: [{ type: 'assert-nope' }],
      updates: [{ action: 'set-properties', updates: { bad: '1' } }] },
  ]);
  const malformedUpdate = [
    { action: 'set-properties', updates: { bad: '1' } },
  ];
  /** Sends a malformed commit to payments; expects 400 and no change. */
  const assertBadRequest = async (body) => {
    const before = await load('payments');
    const response = await lake.rest('POST', tablePath('payments'), body);
    const logged = lake.takeServerErrors();
    assert.equal(response.status, 400,
      `${show(body)} -> ${show(response.body)}`);
    assert.deepEqual(logged, []);
    const after = await load('payments');
    assert.equal(after['metadata-location'], before['metadata-location']);
  };

  await t.test('provision three tables with staging branches', async () => {
    await catalog.createNamespace(promo, { owner: 'promoter' });
    for (const name of tableNames) {
      const created = await lake.rest('POST',
        `/v1/namespaces/${namespacePath(promo)}/tables`, {
          name,
          schema: ledgerSchema(keys[name]),
          // orders is partitioned and sorted so the spec and sort order
          // requirements compare non-default IDs.
          ...(name === 'orders' && {
            'partition-spec': {
              'spec-id': 0,
              fields: [{ 'source-id': 2, 'field-id': 1000, name: 'region',
                transform: 'identity' }],
            },
            'write-order': {
              'order-id': 1,
              fields: [{ 'source-id': 1, transform: 'identity',
                direction: 'asc', 'null-order': 'nulls-first' }],
            },
          }),
          properties: { 'format-version': '2' },
        });
      assert.equal(created.status, 200, show(created.body));
      const first = makeBatch(random, name, nextId, 40);
      nextId += 40;
      await catalog.append(ids[name], first.map(toRow(name)));
      mainRows[name].push(...first);
      const { metadata } = await catalog.loadTableMetadata(ids[name]);
      await catalog.setRef(ids[name], 'staging',
        metadata['current-snapshot-id'], 'branch');
      const staged = makeBatch(random, name, nextId, 25);
      nextId += 25;
      await catalog.append(ids[name], staged.map(toRow(name)),
        { branch: 'staging' });
      stagingRows[name].push(...first, ...staged);
    }
    for (const name of tableNames) {
      assert.deepEqual(await countAndSum(name), totals(mainRows[name]));
      assert.deepEqual(await countAndSum(name, 'staging'),
        totals(stagingRows[name]));
    }
    const { metadata } = await load('orders');
    assert.equal(metadata['default-spec-id'], 0);
    assert.equal(metadata['last-partition-id'], 1000);
    assert.equal(metadata['default-sort-order-id'], 1);
  });

  await t.test('pass and fail every requirement type on a live table', async () => {
    const { metadata } = await load('orders');
    const head = metadata['current-snapshot-id'];
    const stagingHead = metadata.refs.staging['snapshot-id'];
    const forms = [
      ['assert-table-uuid',
        { uuid: metadata['table-uuid'] },
        { uuid: '0193a6a0-0000-7000-8000-0000000000ff' }],
      ['assert-ref-snapshot-id',
        { ref: 'main', 'snapshot-id': head },
        { ref: 'main', 'snapshot-id': stagingHead }],
      ['assert-ref-snapshot-id',
        { ref: 'staging', 'snapshot-id': stagingHead },
        // `null` asserts that the ref does not exist, but staging does.
        { ref: 'staging', 'snapshot-id': null }],
      ['assert-ref-snapshot-id',
        { ref: 'hotfix', 'snapshot-id': null },
        { ref: 'hotfix', 'snapshot-id': head }],
      ['assert-last-assigned-field-id',
        { 'last-assigned-field-id': metadata['last-column-id'] },
        { 'last-assigned-field-id': metadata['last-column-id'] + 1 }],
      ['assert-current-schema-id',
        { 'current-schema-id': metadata['current-schema-id'] },
        { 'current-schema-id': metadata['current-schema-id'] + 1 }],
      ['assert-last-assigned-partition-id',
        { 'last-assigned-partition-id': 1000 },
        // 999 is the value of a table that never had a partition field.
        { 'last-assigned-partition-id': 999 }],
      ['assert-default-spec-id',
        { 'default-spec-id': 0 },
        { 'default-spec-id': 1 }],
      ['assert-default-sort-order-id',
        { 'default-sort-order-id': 1 },
        // 0 is the unsorted order, which every table also has.
        { 'default-sort-order-id': 0 }],
    ];
    for (const [index, [type, passing, failing]] of forms.entries()) {
      const key = `probe.${index}.${type}`;
      const before = await load('orders');
      const rejected = await commit('orders', [{ type, ...failing }], [
        { action: 'set-properties', updates: { [key]: 'failing' } },
      ]);
      await assertUntouched('orders', before, rejected, 409);
      assert.equal(rejected.body.error.type, 'CommitFailedException');
      const accepted = await commit('orders', [{ type, ...passing }], [
        { action: 'set-properties', updates: { [key]: 'passing' } },
      ]);
      assert.equal(accepted.status, 200, `${type} ${
        show(accepted.body)}`);
      assert.notEqual(accepted.body['metadata-location'],
        before['metadata-location']);
      assert.equal(accepted.body.metadata.properties[key], 'passing');
    }
    // All requirements together pass; one stale member fails the lot.
    const fresh = (await load('orders')).metadata;
    const all = forms.map(([type, passing]) => ({ type, ...passing }));
    const before = await load('orders');
    const mixed = await commit('orders', [...all, {
      type: 'assert-current-schema-id', 'current-schema-id': 7,
    }], [{ action: 'set-properties', updates: { combined: 'no' } }]);
    await assertUntouched('orders', before, mixed, 409);
    const combined = await commit('orders', all, [
      { action: 'set-properties', updates: { combined: 'yes' } },
    ]);
    assert.equal(combined.status, 200);
    assert.equal(combined.body.metadata['current-snapshot-id'],
      fresh['current-snapshot-id']);
  });

  await t.test('create a table with stage-create and assert-create', async () => {
    const staged = await lake.rest('POST',
      `/v1/namespaces/${namespacePath(promo)}/tables`, {
        name: 'chargebacks',
        schema: ledgerSchema('chargeback_id'),
        'stage-create': true,
        properties: { owner: 'promoter' },
      });
    assert.equal(staged.status, 200);
    assert.equal(await catalog.tableExists({ namespace: promo,
      name: 'chargebacks' }), false);
    const plan = staged.body.metadata;
    // The Java createTransaction() shape: -1 means "the one added above".
    const createUpdates = [
      { action: 'assign-uuid', uuid: plan['table-uuid'] },
      { action: 'upgrade-format-version', 'format-version': 2 },
      { action: 'add-schema', schema: plan.schemas[0] },
      { action: 'set-current-schema', 'schema-id': -1 },
      { action: 'add-spec', spec: { 'spec-id': 0, fields: [] } },
      { action: 'set-default-spec', 'spec-id': -1 },
      { action: 'add-sort-order', 'sort-order': {
        'order-id': 0, fields: [] } },
      { action: 'set-default-sort-order', 'sort-order-id': -1 },
      { action: 'set-location', location: plan.location },
      { action: 'set-properties', updates: { owner: 'promoter',
        tier: 'gold' } },
    ];
    const created = await commit('chargebacks', [{ type: 'assert-create' }],
      createUpdates);
    assert.equal(created.status, 200, show(created.body));
    const { metadata } = await load('chargebacks');
    assert.equal(metadata['table-uuid'], plan['table-uuid']);
    assert.equal(metadata.location, plan.location);
    assert.equal(metadata.properties.tier, 'gold');
    // Iceberg Java writes -1 (a bigint here) for "no current snapshot".
    assert.equal(Number(metadata['current-snapshot-id'] ?? -1), -1);
    const before = await load('chargebacks');
    // Replaying the create must fail the assert-create requirement.
    const replay = await commit('chargebacks', [{ type: 'assert-create' }],
      createUpdates);
    await assertUntouched('chargebacks', before, replay, 409);
  });

  await t.test('fail assert-create inside a multi-table transaction', {
    skip: 'UNSUPPORTED Polaris: commitTransaction refuses any table change ' +
      'that carries assert-create with 400 "Unsupported operation: ' +
      'commitTranaction with updateForStagedCreate" before evaluating it, ' +
      'so the requirement is never checked inside a transaction',
  }, async () => {
    const before = await load('chargebacks');
    const inTransaction = await transaction([{
      identifier: { namespace: promo, name: 'chargebacks' },
      requirements: [{ type: 'assert-create' }],
      updates: [{ action: 'set-properties', updates: { tier: 'tin' } }],
    }]);
    await assertUntouched('chargebacks', before, inTransaction, 409);
  });

  await t.test('reject malformed requirements with 400 and no side effects', async () => {
    const before = await load('payments');
    const head = before.metadata['current-snapshot-id'];
    // `[null]` and an assert-ref-snapshot-id without `snapshot-id` are
    // covered by the two subtests below.
    const cases = [
      [{ type: 'assert-everything' }],
      [{ type: 7 }],
      ['assert-create'],
      [{}],
      [{ type: 'assert-ref-snapshot-id', 'snapshot-id': head }],
      [{ type: 'assert-ref-snapshot-id', ref: 'main',
        'snapshot-id': String(head) }],
      [{ type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': 1.5 }],
      [{ type: 'assert-table-uuid' }],
      [{ type: 'assert-table-uuid', uuid: 42 }],
      [{ type: 'assert-current-schema-id', 'current-schema-id': '0' }],
      [{ type: 'assert-last-assigned-field-id',
        'last-assigned-field-id': 3.5 }],
      [{ type: 'assert-default-spec-id' }],
      [{ type: 'assert-default-sort-order-id',
        'default-sort-order-id': null }],
    ];
    for (const requirements of cases) {
      await assertBadRequest({ requirements, updates: malformedUpdate });
    }
    // A body without `requirements` is covered by its own subtest below.
    for (const body of [
      { requirements: {}, updates: malformedUpdate },
      { requirements: [], updates: {} },
      { requirements: [], updates: [{ action: 'set-everything' }] },
    ]) {
      await assertBadRequest(body);
    }
    // One malformed change poisons the whole transaction before it runs
    // (its status is checked in its own subtest below).
    const poisoned = await poisonedTransaction();
    assert.ok(poisoned.status >= 400 && poisoned.status < 500,
      show(poisoned.body));
    assert.equal((await load('orders')).metadata.properties.bad, undefined);
    const after = await load('payments');
    assert.equal(after['metadata-location'], before['metadata-location']);
    lake.assertNoServerErrors();
  });

  await t.test('answer a poisoned transaction with 400', {
    todo: 'BUG Polaris/Iceberg Java: an unknown requirement type inside ' +
      'POST /v1/transactions/commit is answered 406 Not Acceptable: ' +
      'Iceberg Java UpdateRequirementParser.fromJson throws ' +
      'UnsupportedOperationException ("Unrecognized update requirement. ' +
      'Cannot convert to json: assert-nope") and Polaris maps that ' +
      'exception to 406, a content-negotiation status, where the spec ' +
      'answers a malformed request with 400 (the same requirement in a ' +
      'single-table commit is a 400)',
  }, async () => {
    const poisoned = await poisonedTransaction();
    assert.equal(poisoned.status, 400, show(poisoned.body));
  });

  await t.test('reject a null requirement with 400, not a server error', {
    todo: 'BUG Polaris: a `null` element in `requirements` answers 500 ' +
      'NullPointerException ("Cannot invoke UpdateRequirement.validate() ' +
      'because requirement is null"): Polaris binds the body to its own ' +
      'CommitTableRequest bean, whose Jackson list deserialization turns ' +
      'JSON null into a null element instead of going through Iceberg\'s ' +
      'UpdateRequirementParser, which rejects non-object values',
  }, async () => {
    await assertBadRequest({ requirements: [null], updates: malformedUpdate });
  });

  await t.test('reject an assert-ref-snapshot-id without snapshot-id', {
    todo: 'BUG Iceberg Java: UpdateRequirementParser.readAssertRefSnapshotId ' +
      'reads `snapshot-id` with JsonUtil.getLongOrNull, so a requirement ' +
      'that omits the field the REST spec marks required (it may be null, ' +
      'not absent) means "ref must not exist" and Polaris answers 409 ' +
      'CommitFailedException ("branch main was created concurrently"), ' +
      'which clients retry, instead of 400',
  }, async () => {
    await assertBadRequest({
      requirements: [{ type: 'assert-ref-snapshot-id', ref: 'main' }],
      updates: malformedUpdate,
    });
  });

  await t.test('reject a commit body without requirements', {
    todo: 'BUG Iceberg Java/Polaris: CommitTableRequest requires both ' +
      '`requirements` and `updates` in the REST spec, but ' +
      'UpdateTableRequestParser.fromJson only reads `requirements` when ' +
      'present (hasNonNull) and Polaris\'s CommitTableRequest bean is just ' +
      'as lenient, so an unguarded commit without the field is applied ' +
      '(200, new metadata file)',
  }, async () => {
    await assertBadRequest({ updates: [{ action: 'set-properties',
      updates: { 'probe.no-requirements': '1' } }] });
  });

  await t.test('promote three staging branches atomically or not at all', async () => {
    const promotion = async () => Promise.all(tableNames.map(async (name) => {
      const { metadata } = await load(name);
      return {
        identifier: ids[name],
        requirements: [
          { type: 'assert-table-uuid', uuid: metadata['table-uuid'] },
          { type: 'assert-ref-snapshot-id', ref: 'main',
            'snapshot-id': metadata['current-snapshot-id'] },
          { type: 'assert-ref-snapshot-id', ref: 'staging',
            'snapshot-id': metadata.refs.staging['snapshot-id'] },
        ],
        updates: [{
          action: 'set-snapshot-ref',
          'ref-name': 'main',
          type: 'branch',
          'snapshot-id': metadata.refs.staging['snapshot-id'],
        }],
      };
    }));
    const planned = await promotion();
    // A late batch lands on refunds/staging after the promoter planned.
    const late = makeBatch(random, 'refunds', nextId, 7);
    nextId += 7;
    await catalog.append(ids.refunds, late.map(toRow('refunds')),
      { branch: 'staging' });
    stagingRows.refunds.push(...late);
    const before = await Promise.all(tableNames.map(load));
    const stale = await transaction(planned);
    assert.equal(stale.status, 409, show(stale.body));
    assert.equal(stale.body.error.type, 'CommitFailedException');
    for (const [index, name] of tableNames.entries()) {
      const after = await load(name);
      assert.equal(after['metadata-location'],
        before[index]['metadata-location'], `${name} moved`);
      assert.deepEqual(await countAndSum(name), totals(mainRows[name]));
    }
    // Re-plan against fresh metadata and promote everything at once.
    const promoted = await transaction(await promotion());
    assert.equal(promoted.status, 204, show(promoted.body));
    for (const name of tableNames) {
      const { metadata } = await load(name);
      assert.equal(metadata['current-snapshot-id'],
        metadata.refs.staging['snapshot-id']);
      assert.equal(metadata.refs.main['snapshot-id'],
        metadata['current-snapshot-id']);
      mainRows[name] = [...stagingRows[name]];
      assert.deepEqual(await countAndSum(name), totals(mainRows[name]));
      const [[current]] = await lake.rows(
        `SELECT snapshot_id FROM promo.${name}.history ` +
          'ORDER BY made_current_at DESC LIMIT 1', sql);
      assert.equal(current, metadata['current-snapshot-id']);
    }
    const byRegion = await lake.rows(
      'SELECT region, COUNT(*), SUM(amount) FROM refunds ' +
        'GROUP BY region ORDER BY region', sql);
    const expected = new Map();
    for (const row of mainRows.refunds) {
      const entry = expected.get(row.region) ?? [0n, 0n];
      entry[0] += 1n;
      entry[1] += row.cents;
      expected.set(row.region, entry);
    }
    assert.deepEqual(byRegion, [...expected.entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([region, [count, cents]]) => [region, count, money(cents)]));
    assert.equal(units(byRegion.reduce((sum, row) =>
      money(units(sum) + units(row[2])), '0.00')),
    mainRows.refunds.reduce((sum, row) => sum + row.cents, 0n));
  });

  await t.test('apply duplicate and contradictory updates in order', async () => {
    const before = await load('payments');
    const head = before.metadata['current-snapshot-id'];
    const applied = await commit('payments', [], [
      { action: 'set-properties', updates: { k: 'one', keep: 'x' } },
      { action: 'set-properties', updates: { k: 'two' } },
      { action: 'remove-properties', removals: ['k'] },
      { action: 'set-properties', updates: { k: 'three' } },
      { action: 'set-snapshot-ref', 'ref-name': 'tmp', type: 'tag',
        'snapshot-id': head },
      { action: 'remove-snapshot-ref', 'ref-name': 'tmp' },
      { action: 'set-snapshot-ref', 'ref-name': 'audit', type: 'tag',
        'snapshot-id': head },
    ]);
    assert.equal(applied.status, 200, show(applied.body));
    const { metadata } = applied.body;
    assert.equal(metadata.properties.k, 'three');
    assert.equal(metadata.properties.keep, 'x');
    assert.deepEqual(Object.keys(metadata.refs).sort(),
      ['audit', 'main', 'staging']);
    // Evolve schema, spec, and sort order with "last added" references.
    const evolved = {
      ...ledgerSchema('payment_id'),
      'schema-id': 1,
      fields: [...ledgerSchema('payment_id').fields,
        { id: 4, name: 'method', required: false, type: 'string' }],
    };
    const evolve = await commit('payments', [
      { type: 'assert-current-schema-id', 'current-schema-id': 0 },
      { type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 3 },
      { type: 'assert-last-assigned-partition-id',
        'last-assigned-partition-id': 999 },
      { type: 'assert-default-spec-id', 'default-spec-id': 0 },
      { type: 'assert-default-sort-order-id', 'default-sort-order-id': 0 },
    ], [
      { action: 'add-schema', schema: evolved },
      { action: 'set-current-schema', 'schema-id': -1 },
      { action: 'add-spec', spec: { 'spec-id': 1, fields: [{
        'source-id': 2, 'field-id': 1000, name: 'region',
        transform: 'identity' }] } },
      { action: 'set-default-spec', 'spec-id': -1 },
      { action: 'add-sort-order', 'sort-order': { 'order-id': 1, fields: [{
        'source-id': 1, transform: 'identity', direction: 'desc',
        'null-order': 'nulls-last' }] } },
      { action: 'set-default-sort-order', 'sort-order-id': -1 },
    ]);
    assert.equal(evolve.status, 200, show(evolve.body));
    const after = evolve.body.metadata;
    assert.equal(after['current-schema-id'], 1);
    assert.equal(after['last-column-id'], 4);
    assert.equal(after['default-spec-id'], 1);
    assert.equal(after['last-partition-id'], 1000);
    assert.equal(after['default-sort-order-id'], 1);
    assert.deepEqual(await countAndSum('payments'),
      totals(mainRows.payments));
    // Requests that can never apply are rejected without side effects.
    // Iceberg Java treats an add-schema's schema-id as a hint: a schema
    // identical to an existing one reuses that ID, so the duplicate pair
    // is a no-op (200, same metadata file) rather than an error.
    for (const [updates, noOpAllowed] of [
      [[{ action: 'add-schema', schema: { ...evolved, 'schema-id': 2 } },
        { action: 'add-schema', schema: { ...evolved, 'schema-id': 2 } }],
      true],
      // Unknown default sort order and spec IDs: see the next subtest.
      [[{ action: 'set-current-schema', 'schema-id': 42 }], false],
      [[{ action: 'remove-schemas', 'schema-ids': [1] }], false],
      [[{ action: 'set-snapshot-ref', 'ref-name': 'ghost', type: 'branch',
        'snapshot-id': 12_345 }], false],
      [[{ action: 'set-snapshot-ref', 'ref-name': 'main', type: 'tag',
        'snapshot-id': head }], false],
    ]) {
      const current = await load('payments');
      const response = await commit('payments', [], updates);
      const rejected = response.status >= 400 && response.status < 500;
      assert.ok(rejected || (noOpAllowed && response.status === 200),
        `${show(updates)} -> ${response.status}`);
      const unchanged = await load('payments');
      assert.equal(unchanged['metadata-location'],
        current['metadata-location']);
    }
    lake.assertNoServerErrors();
  });

  await t.test('reject default spec and sort order IDs that do not exist', {
    todo: 'BUG Iceberg Java: TableMetadata.Builder.setDefaultSortOrder(int) ' +
      'and setDefaultPartitionSpec(int) store an unknown ID without ' +
      'checking it (set-current-schema does check), and building the ' +
      'metadata then dereferences the missing order/spec in ' +
      'SortOrder/PartitionSpec.checkCompatibility, so Polaris answers ' +
      '500 NullPointerException ("Cannot read field fields because ' +
      'sortOrder is null") instead of a 4xx',
  }, async () => {
    for (const updates of [
      [{ action: 'set-default-sort-order', 'sort-order-id': 42 }],
      [{ action: 'set-default-spec', 'spec-id': 42 }],
    ]) {
      const current = await load('payments');
      const response = await commit('payments', [], updates);
      const logged = lake.takeServerErrors();
      const unchanged = await load('payments');
      assert.equal(unchanged['metadata-location'],
        current['metadata-location']);
      assert.ok(response.status >= 400 && response.status < 500,
        `${show(updates)} -> ${response.status} ${show(response.body)}`);
      assert.deepEqual(logged, []);
    }
  });

  await t.test('reject a last-added reference with nothing added as 400', async () => {
    for (const update of [
      { action: 'set-current-schema', 'schema-id': -1 },
      { action: 'set-default-spec', 'spec-id': -1 },
      { action: 'set-default-sort-order', 'sort-order-id': -1 },
    ]) {
      const before = await load('refunds');
      const response = await commit('refunds', [], [update]);
      await assertUntouched('refunds', before, response, 400);
    }
  });

  await t.test('treat an empty update list as a pure requirement check', async () => {
    const before = await load('orders');
    const { metadata } = before;
    const passing = await commit('orders', [
      { type: 'assert-table-uuid', uuid: metadata['table-uuid'] },
      { type: 'assert-ref-snapshot-id', ref: 'main',
        'snapshot-id': metadata['current-snapshot-id'] },
    ], []);
    assert.equal(passing.status, 200);
    assert.equal(passing.body['metadata-location'],
      before['metadata-location']);
    const failing = await commit('orders', [
      { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
    ], []);
    await assertUntouched('orders', before, failing, 409);
    const noRequirements = await commit('orders', [], []);
    assert.equal(noRequirements.status, 200);
    assert.equal(noRequirements.body['metadata-location'],
      before['metadata-location']);
  });

  await t.test('skip the write for a transaction that changes nothing', async () => {
    const before = await Promise.all(tableNames.map(load));
    const inTransaction = await transaction(tableNames.map((name, index) => ({
      identifier: ids[name],
      requirements: [{ type: 'assert-table-uuid',
        uuid: before[index].metadata['table-uuid'] }],
      updates: [],
    })));
    assert.equal(inTransaction.status, 204);
    for (const [index, name] of tableNames.entries()) {
      assert.equal((await load(name))['metadata-location'],
        before[index]['metadata-location'], name);
    }
  });

  await t.test('compare table UUIDs case-insensitively', async () => {
    const { metadata } = await load('orders');
    const response = await commit('orders', [{
      type: 'assert-table-uuid',
      uuid: metadata['table-uuid'].toUpperCase(),
    }], [{ action: 'set-properties', updates: { 'uuid.case': 'upper' } }]);
    assert.equal(response.status, 200, show(response.body));
  });

  await t.test('finish with consistent tables and no server errors', async () => {
    for (const name of tableNames) {
      assert.deepEqual(await countAndSum(name), totals(mainRows[name]));
    }
    lake.assertNoServerErrors();
  });
});
