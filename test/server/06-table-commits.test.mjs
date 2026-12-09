import { test } from 'node:test';

import {
  Agent,
  IcebergError,
  assert,
  createNamespace,
  httpRequest,
  integerArray,
  isEncryptedKey,
  isPartitionSpec,
  isSnapshot,
  isSortOrder,
  join,
  longLike,
  parseCommitRequirements,
  parseCreatePartitionSpec,
  parseCreateSchema,
  parseCreateTableSchema,
  parseCreateSortOrder,
  reassignCreatePartitionSpec,
  reassignCreateSortOrder,
  parseIcebergJson,
  parseInteger,
  parseLong,
  parsePartitionStatisticsFile,
  parseTableStatisticsFile,
  parseTableUpdates,
  rm,
  startBackendServer,
  startServer,
  stringifyIcebergJson,
  token,
} from './support.mjs';

test('parses table commit requirements and update variants', () => {
  const requirements = parseCommitRequirements([
    { type: 'assert-create' },
    { type: 'assert-table-uuid', uuid: 'table-uuid' },
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': null },
    { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': 12n },
    { type: 'assert-last-assigned-field-id', 'last-assigned-field-id': 1 },
    { type: 'assert-current-schema-id', 'current-schema-id': 0 },
    {
      type: 'assert-last-assigned-partition-id',
      'last-assigned-partition-id': 1000,
    },
    { type: 'assert-default-spec-id', 'default-spec-id': 0 },
    { type: 'assert-default-sort-order-id', 'default-sort-order-id': 0 },
  ]);
  assert.equal(requirements.length, 9);
  assert.equal(requirements[2]['snapshot-id'], null);
  assert.equal(requirements[3]['snapshot-id'], 12n);

  const updates = parseTableUpdates([
    { action: 'assign-uuid', uuid: 'table-uuid' },
    ...[1, 2, 3, 4].map((formatVersion) => ({
      action: 'upgrade-format-version',
      'format-version': formatVersion,
    })),
    {
      action: 'add-schema',
      schema: {
        type: 'struct',
        'schema-id': 1,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    },
    { action: 'set-location', location: 'file:///warehouse/next' },
    { action: 'set-properties', updates: { owner: 'catalog' } },
    { action: 'remove-properties', removals: ['owner'] },
    { action: 'set-current-schema', 'schema-id': 1 },
    { action: 'remove-schemas', 'schema-ids': [0] },
    {
      action: 'add-spec',
      spec: {
        'spec-id': 1,
        fields: [{
          'field-id': 1000,
          name: 'id_bucket',
          transform: 'bucket[16]',
          'source-id': 1,
        }],
      },
    },
    { action: 'set-default-spec', 'spec-id': 1 },
    { action: 'remove-partition-specs', 'spec-ids': [0] },
    {
      action: 'add-sort-order',
      'sort-order': {
        'order-id': 1,
        fields: [{
          'source-id': 1,
          transform: 'identity',
          direction: 'asc',
          'null-order': 'nulls-first',
        }],
      },
    },
    { action: 'set-default-sort-order', 'sort-order-id': 1 },
    {
      action: 'set-snapshot-ref',
      type: 'branch',
      'ref-name': 'main',
      'snapshot-id': 12n,
      'min-snapshots-to-keep': 3,
      'max-snapshot-age-ms': 60_000n,
      'max-ref-age-ms': 120_000n,
    },
    {
      action: 'set-snapshot-ref',
      type: 'tag',
      'ref-name': 'release',
      'snapshot-id': 12,
    },
    { action: 'remove-snapshot-ref', 'ref-name': 'release' },
    {
      action: 'add-snapshot',
      snapshot: {
        'snapshot-id': 12n,
        'timestamp-ms': 123,
        'manifest-list': 'file:///warehouse/metadata/snap.avro',
      },
    },
    { action: 'remove-snapshots', 'snapshot-ids': [12n, 13] },
    {
      action: 'set-statistics',
      statistics: {
        'snapshot-id': 12n,
        'statistics-path': 'file:///warehouse/metadata/stats.avro',
        'file-size-in-bytes': 10n,
        'file-footer-size-in-bytes': 4n,
        'blob-metadata': [{
          type: 'apache-datasketches-theta-v1',
          fields: [1],
          'snapshot-id': 12n,
          'sequence-number': 3n,
          properties: { estimator: 'theta' },
        }],
        'key-metadata': 'encrypted-statistics-key',
      },
    },
    { action: 'remove-statistics', 'snapshot-id': 12n },
    {
      action: 'set-partition-statistics',
      'partition-statistics': {
        'snapshot-id': 12n,
        'statistics-path': 'file:///warehouse/metadata/partition-stats.avro',
        'file-size-in-bytes': 8n,
      },
    },
    { action: 'remove-partition-statistics', 'snapshot-id': 12n },
    {
      action: 'add-encryption-key',
      'encryption-key': {
        'key-id': 'key-1',
        'encrypted-key-metadata': 'encrypted',
        'encrypted-by-id': 'kms-1',
        properties: { kms: 'local' },
      },
    },
    { action: 'remove-encryption-key', 'key-id': 'key-1' },
  ]);
  assert.equal(updates.length, 27);
  assert.deepEqual(
    updates.slice(1, 5).map(({ 'format-version': formatVersion }) =>
      formatVersion),
    [1, 2, 3, 4],
  );
  assert.equal(
    updates.find(({ action }) => action === 'set-snapshot-ref')?.type,
    'branch',
  );

  for (const [input, message] of [
    [null, 'requirements must be an array'],
    [[{}], 'Each commit requirement must have a type'],
    [[{ type: 'unsupported' }], 'Unsupported commit requirement'],
  ]) {
    assert.throws(
      () => parseCommitRequirements(input),
      new RegExp(message, 'u'),
    );
  }
  for (const [input, message] of [
    [null, 'updates must be an array'],
    [[null], 'Each table update must have an action'],
    [[{ action: 'unsupported' }], 'Unsupported table update'],
    [
      [{ action: 'upgrade-format-version', 'format-version': 5 }],
      'format-version',
    ],
    [[{ action: 'remove-properties', removals: [1] }], 'removals'],
    [[{ action: 'remove-schemas', 'schema-ids': ['one'] }], 'schema-ids'],
    [
      { action: 'set-snapshot-ref', type: 'invalid' },
      'updates must be an array',
    ],
    [[{ action: 'set-snapshot-ref', type: 'invalid' }], 'branch or tag'],
    [[{ action: 'add-snapshot', snapshot: {} }], 'Iceberg snapshot'],
    [[{ action: 'remove-snapshots', 'snapshot-ids': ['12'] }], 'snapshot-ids'],
    [
      [{ action: 'add-encryption-key', 'encryption-key': {} }],
      'encryption-key',
    ],
    [[{ action: 'set-statistics', statistics: {} }], 'statistics file'],
  ]) {
    assert.throws(
      () => parseTableUpdates(input),
      new RegExp(message, 'u'),
    );
  }

  assert.equal(longLike(7n), true);
  assert.equal(longLike(7), true);
  for (const candidate of [undefined, '7', 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.equal(longLike(candidate), false);
    assert.throws(() => parseLong(candidate, 'long'), { status: 400 });
  }
  assert.equal(parseInteger(-1, 'integer'), -1);
  assert.throws(() => parseInteger(1n, 'integer'), { status: 400 });
  assert.deepEqual(integerArray([]), true);
  assert.equal(integerArray([1, 2]), true);
  assert.equal(integerArray([1, 1.5]), false);

  const partitionField = {
    'field-id': 1000,
    name: 'id_bucket',
    transform: 'bucket[16]',
    'source-id': 1,
  };
  assert.equal(isPartitionSpec({ 'spec-id': 0, fields: [partitionField] }),
    true);
  for (const candidate of [
    null,
    { 'spec-id': '0', fields: [] },
    { 'spec-id': 0, fields: {} },
    { 'spec-id': 0, fields: [{}] },
  ]) {
    assert.equal(isPartitionSpec(candidate), false);
  }
  assert.equal(isSortOrder({ 'order-id': 0, fields: [] }), true);
  assert.equal(isSortOrder({
    'order-id': 1,
    fields: [
      {
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      },
      {
        'source-ids': [1, 2],
        transform: 'bucket[16]',
        direction: 'desc',
        'null-order': 'nulls-last',
      },
    ],
  }), true);
  assert.equal(isSortOrder({ 'order-id': 0, fields: [{ direction: 'asc' }] }),
    false);

  const validSnapshot = {
    'snapshot-id': 1n,
    'timestamp-ms': 1,
    'manifest-list': 'file:///warehouse/metadata/snap.avro',
  };
  assert.equal(isSnapshot(validSnapshot), true);
  for (const candidate of [
    { ...validSnapshot, 'parent-snapshot-id': 'bad' },
    { ...validSnapshot, 'sequence-number': 1.5 },
    { ...validSnapshot, 'first-row-id': 'bad' },
    { ...validSnapshot, 'added-rows': 'bad' },
    { ...validSnapshot, 'schema-id': 0.5 },
    { ...validSnapshot, summary: { operation: 1 } },
    { ...validSnapshot, manifests: [] },
  ]) {
    assert.equal(isSnapshot(candidate), false);
  }
  assert.equal(isEncryptedKey({
    'key-id': 'key-1',
    'encrypted-key-metadata': 'opaque',
  }), true);
  assert.equal(isEncryptedKey({
    'key-id': 'key-1',
    'encrypted-key-metadata': 'opaque',
    'encrypted-by-id': 1,
  }), false);
  assert.equal(isEncryptedKey({
    'key-id': 'key-1',
    'encrypted-key-metadata': 'opaque',
    properties: { provider: 1 },
  }), false);

  const parsedSpec = parseCreatePartitionSpec({
    'spec-id': null,
    fields: [
      partitionField,
      { name: 'pair', transform: 'identity', 'source-ids': [1, 2] },
    ],
  });
  assert.equal(parsedSpec['spec-id'], 0);
  assert.deepEqual(parsedSpec.fields.map(({ 'field-id': fieldId }) => fieldId),
    [1000, 1001]);
  assert.equal(parseCreatePartitionSpec(undefined), undefined);
  assert.equal(parseCreatePartitionSpec(null), undefined);
  for (const candidate of [
    [],
    { 'spec-id': 'bad', fields: [] },
    { fields: [{ name: 'bad', transform: 'identity' }] },
    { fields: [{
      name: 'bad', transform: 'identity', 'source-id': 1, 'source-ids': [1],
    }] },
  ]) {
    assert.throws(() => parseCreatePartitionSpec(candidate), { status: 400 });
  }
  const sortOrder = {
    'order-id': 0,
    fields: [{
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-first',
    }],
  };
  assert.equal(parseCreateSortOrder(undefined), undefined);
  assert.equal(parseCreateSortOrder(null), undefined);
  assert.strictEqual(parseCreateSortOrder(sortOrder), sortOrder);
  assert.throws(() => parseCreateSortOrder({ fields: [] }), { status: 400 });
  const schema = { type: 'struct', 'schema-id': 0, fields: [] };
  assert.strictEqual(parseCreateSchema(schema), schema);
  assert.throws(() => parseCreateSchema({ type: 'list' }));
  assert.throws(() => parseCreateSchema({
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 0, name: 'spark_id', required: false, type: 'long' }],
  }), /Invalid or duplicate field ID 0/u);

  const createSchema = parseCreateTableSchema({
    type: 'struct',
    'schema-id': 42,
    'identifier-field-ids': [0],
    fields: [
      { id: 0, name: 'id', required: true, type: 'long' },
      {
        id: 7,
        name: 'profile',
        required: false,
        type: {
          type: 'struct',
          fields: [{ id: 8, name: 'name', required: false, type: 'string' }],
        },
      },
      {
        id: 9,
        name: 'tags',
        required: false,
        type: {
          type: 'list',
          'element-id': 10,
          element: 'string',
          'element-required': false,
        },
      },
      {
        id: 11,
        name: 'attributes',
        required: false,
        type: {
          type: 'map',
          'key-id': 12,
          key: 'string',
          'value-id': 13,
          value: {
            type: 'struct',
            fields: [{ id: 14, name: 'rank', required: false, type: 'int' }],
          },
          'value-required': false,
        },
      },
    ],
  });
  assert.equal(createSchema.schema['schema-id'], 0);
  assert.deepEqual(
    createSchema.schema.fields.map(({ id }) => id),
    [1, 2, 4, 6],
  );
  assert.deepEqual(createSchema.schema['identifier-field-ids'], [1]);
  assert.deepEqual(
    createSchema.schema.fields[1].type.fields.map(({ id }) => id),
    [3],
  );
  assert.equal(createSchema.schema.fields[2].type['element-id'], 5);
  assert.deepEqual([
    createSchema.schema.fields[3].type['key-id'],
    createSchema.schema.fields[3].type['value-id'],
    createSchema.schema.fields[3].type.value.fields[0].id,
  ], [7, 8, 9]);

  const createPartitionSpec = reassignCreatePartitionSpec(
    parseCreatePartitionSpec({
      'spec-id': 9,
      fields: [
        { name: 'profile_name', transform: 'identity', 'source-id': 8 },
        { name: 'id_and_name', transform: 'identity', 'source-ids': [0, 8] },
      ],
    }),
    createSchema.fieldIds,
  );
  assert.deepEqual(createPartitionSpec, {
    'spec-id': 0,
    fields: [
      {
        'field-id': 1000,
        name: 'profile_name',
        transform: 'identity',
        'source-id': 3,
      },
      {
        'field-id': 1001,
        name: 'id_and_name',
        transform: 'identity',
        'source-ids': [1, 3],
      },
    ],
  });
  assert.deepEqual(
    reassignCreateSortOrder(parseCreateSortOrder({
      'order-id': 8,
      fields: [{
        'source-id': 0,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      }],
    }), createSchema.fieldIds),
    {
      'order-id': 1,
      fields: [{
        'source-id': 1,
        transform: 'identity',
        direction: 'asc',
        'null-order': 'nulls-first',
      }],
    },
  );
  assert.throws(() => parseCreateTableSchema({
    type: 'struct',
    'schema-id': 0,
    'identifier-field-ids': [0],
    fields: [
      { id: 0, name: 'left', required: true, type: 'long' },
      { id: 0, name: 'right', required: true, type: 'long' },
    ],
  }), /ambiguous/u);

  assert.throws(() => parsePartitionStatisticsFile(null), { status: 400 });
  assert.throws(() => parseTableStatisticsFile({}), { status: 400 });
  assert.deepEqual(parseTableStatisticsFile({
    'snapshot-id': 12,
    'statistics-path': 'file:///warehouse/metadata/stats.avro',
    'file-size-in-bytes': 10,
    'file-footer-size-in-bytes': 4,
    'blob-metadata': [],
  }), {
    'snapshot-id': 12n,
    'statistics-path': 'file:///warehouse/metadata/stats.avro',
    'file-size-in-bytes': 10n,
    'file-footer-size-in-bytes': 4n,
    'blob-metadata': [],
  });
});

test('retries table commit conflicts and reports unknown commit state', async (t) => {
  const entries = new Map();
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        return existing.clone();
      }
      const response = await execute();
      if (response.status < 500) {
        entries.set(key, response.clone());
      }
      return response;
    },
  };
  let failTableResponse = false;
  const app = await startBackendServer({
    idempotency: { store },
    loadTableEnrichment: async () => {
      if (failTableResponse) {
        throw new Error('table response enrichment failed');
      }
      return {};
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'events',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    }),
  });
  assert.equal(created.status, 200);
  const originalCommit = app.catalog.commitTableMetadata.bind(app.catalog);
  const commitProperties = (value, headers = app.headers) => fetch(
    `${app.base}/v1/namespaces/analytics/tables/events`,
    {
      method: 'POST',
      headers,
      body: JSON.stringify({
        requirements: [],
        updates: [{ action: 'set-properties', updates: { changed: value } }],
      }),
    },
  );

  let attempts = 0;
  app.catalog.commitTableMetadata = async (...args) => {
    attempts += 1;
    if (attempts === 1) {
      throw new IcebergError('COMMIT_CONFLICT');
    }
    return await originalCommit(...args);
  };
  const retried = await commitProperties('retried');
  app.catalog.commitTableMetadata = originalCommit;
  assert.equal(retried.status, 200);
  assert.equal(attempts, 2);

  const originalLoadTable = app.catalog.loadTable.bind(app.catalog);
  let conflictReloads = 0;
  app.catalog.loadTable = async (...args) => {
    const table = await originalLoadTable(...args);
    conflictReloads += 1;
    return conflictReloads > 1
      ? {
          ...table,
          metadata: {
            ...table.metadata,
            'table-uuid': 'a0000000-0000-4000-8000-000000000001',
          },
        }
      : table;
  };
  attempts = 0;
  app.catalog.commitTableMetadata = async () => {
    attempts += 1;
    throw new IcebergError('COMMIT_CONFLICT');
  };
  const changedUuid = await commitProperties('uuid-changed');
  app.catalog.commitTableMetadata = originalCommit;
  app.catalog.loadTable = originalLoadTable;
  assert.equal(changedUuid.status, 409);
  assert.equal(
    (await changedUuid.json()).error.type,
    'CommitFailedException',
  );
  assert.equal(attempts, 1);

  attempts = 0;
  app.catalog.commitTableMetadata = async () => {
    attempts += 1;
    throw new IcebergError('COMMIT_CONFLICT');
  };
  const exhausted = await commitProperties('exhausted');
  app.catalog.commitTableMetadata = originalCommit;
  assert.equal(exhausted.status, 409);
  assert.equal(attempts, 5);

  app.catalog.commitTableMetadata = async () => {
    throw new Error('database connection lost during commit');
  };
  const response = await commitProperties('unknown');
  app.catalog.commitTableMetadata = originalCommit;
  assert.equal(response.status, 500);
  assert.equal(
    (await response.json()).error.type,
    'CommitStateUnknownException',
  );
  failTableResponse = true;
  const idempotencyHeaders = {
    ...app.headers,
    'idempotency-key': '0195f866-1234-7abc-8abc-123456789abd',
  };
  const lostResponse = await commitProperties(
    'committed-response-lost',
    idempotencyHeaders,
  );
  failTableResponse = false;
  assert.equal(lostResponse.status, 200);
  const lostBody = parseIcebergJson(await lostResponse.text());
  assert.equal(
    lostBody.metadata.properties.changed,
    'committed-response-lost',
  );
  assert.equal(entries.size, 1);
  const replay = await commitProperties(
    'committed-response-lost',
    idempotencyHeaders,
  );
  assert.equal(replay.status, 200);
  assert.equal(
    parseIcebergJson(await replay.text()).metadata.properties.changed,
    'committed-response-lost',
  );
  assert.equal(entries.size, 1);
});

test('replays a successful idempotent commit after client disconnect', async (t) => {
  const entries = new Map();
  let releaseExecution;
  const executionFinished = new Promise((resolve) => {
    releaseExecution = resolve;
  });
  const store = {
    async run(request, execute) {
      const key = `${request.scope}:${request.key}`;
      const existing = entries.get(key);
      if (existing) {
        return existing.clone();
      }
      try {
        const response = await execute();
        if (response.status < 500) {
          entries.set(key, response.clone());
        }
        return response;
      } finally {
        releaseExecution();
      }
    },
  };
  const app = await startBackendServer({ idempotency: { store } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      name: 'events',
      schema: {
        type: 'struct',
        'schema-id': 0,
        fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
      },
    }),
  });
  assert.equal(created.status, 200);
  const table = parseIcebergJson(await created.text());
  const nextSchema = structuredClone(table.metadata.schemas[0]);
  nextSchema['schema-id'] = 1;
  let releaseCommit;
  const commitGate = new Promise((resolve) => {
    releaseCommit = resolve;
  });
  let resolveCommitStarted;
  const commitStarted = new Promise((resolve) => {
    resolveCommitStarted = resolve;
  });
  let resolveActualCommit;
  const actualCommitFinished = new Promise((resolve) => {
    resolveActualCommit = resolve;
  });
  const originalCommit = app.catalog.commitTableMetadata.bind(app.catalog);
  app.catalog.commitTableMetadata = async (
    identifier,
    baseLocation,
    metadata,
    options,
  ) => {
    resolveCommitStarted();
    const actualCommit = (async () => {
      try {
        await commitGate;
        return await originalCommit(identifier, baseLocation, metadata, {});
      } finally {
        resolveActualCommit();
      }
    })();
    const signal = options?.signal;
    if (!signal) {
      return await actualCommit;
    }
    const aborted = new Promise((resolve, reject) => {
      const rejectAborted = () => reject(
        signal.reason ?? new Error('request aborted'),
      );
      if (signal.aborted) {
        rejectAborted();
      } else {
        signal.addEventListener('abort', rejectAborted, { once: true });
      }
    });
    return await Promise.race([actualCommit, aborted]);
  };
  const key = '0195f866-1234-7abc-8abc-123456789ab1';
  const body = stringifyIcebergJson({
    requirements: [{
      type: 'assert-current-schema-id',
      'current-schema-id': 0,
    }],
    updates: [
      { action: 'add-schema', schema: nextSchema },
      { action: 'set-current-schema', 'schema-id': -1 },
    ],
  });
  const port = Number(new URL(app.base).port);
  const request = httpRequest(
    app.base + '/v1/namespaces/analytics/tables/events',
    {
      method: 'POST',
      headers: {
        ...app.headers,
        'idempotency-key': key,
        'content-length': Buffer.byteLength(body),
      },
    },
    (response) => response.resume(),
  );
  request.on('error', () => {});
  request.end(body);
  await commitStarted;
  request.destroy();
  for (let attempt = 0; attempt < 100 &&
    app.server.getMetrics().failedRequests === 0; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.ok(app.server.getMetrics().failedRequests > 0);
  releaseCommit();
  await actualCommitFinished;
  await executionFinished;
  assert.equal(entries.size, 1);
  const replay = await fetch(
    `http://127.0.0.1:${port}/v1/namespaces/analytics/tables/events`,
    {
      method: 'POST',
      headers: { ...app.headers, 'idempotency-key': key },
      body,
    },
  );
  assert.equal(replay.status, 200);
  const replayedTable = parseIcebergJson(await replay.text());
  assert.equal(replayedTable.metadata['current-schema-id'], 1);
  assert.equal(entries.size, 1);
});

test('replays assert-create after the commit finishes during disconnect',
  async (t) => {
    const entries = new Map();
    let resolveExecutionFinished;
    const executionFinished = new Promise((resolve) => {
      resolveExecutionFinished = resolve;
    });
    const store = {
      async run(request, execute) {
        const key = `${request.scope}:${request.key}`;
        const existing = entries.get(key);
        if (existing) {
          return existing.clone();
        }
        try {
          const response = await execute();
          if (response.status < 500) {
            entries.set(key, response.clone());
          }
          return response;
        } finally {
          resolveExecutionFinished();
        }
      },
    };
    const app = await startBackendServer({ idempotency: { store } });
    t.after(async () => {
      await app.server.close();
      await rm(app.directory, { recursive: true, force: true });
    });
    await createNamespace(app.base, app.headers, ['analytics']);

    const stagedResponse = await fetch(
      `${app.base}/v1/namespaces/analytics/tables`,
      {
        method: 'POST',
        headers: app.headers,
        body: JSON.stringify({
          name: 'staged',
          schema: {
            type: 'struct',
            'schema-id': 0,
            fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
          },
          'stage-create': true,
        }),
      },
    );
    assert.equal(stagedResponse.status, 200);
    const staged = await stagedResponse.json();
    const metadata = staged.metadata;
    const updates = [
      { action: 'assign-uuid', uuid: metadata['table-uuid'] },
      { action: 'add-schema', schema: metadata.schemas[0] },
      { action: 'set-current-schema', 'schema-id': -1 },
      { action: 'add-spec', spec: metadata['partition-specs'][0] },
      { action: 'set-default-spec', 'spec-id': -1 },
      {
        action: 'add-sort-order',
        'sort-order': metadata['sort-orders'][0],
      },
      { action: 'set-default-sort-order', 'sort-order-id': -1 },
      { action: 'set-location', location: metadata.location },
      { action: 'set-properties', updates: metadata.properties },
    ];

    let resolveCommitFinished;
    const commitFinished = new Promise((resolve) => {
      resolveCommitFinished = resolve;
    });
    let resolveRequestAborted;
    const requestAborted = new Promise((resolve) => {
      resolveRequestAborted = resolve;
    });
    const originalCommitTransaction =
      app.catalog.commitTableMetadataTransaction;
    app.catalog.commitTableMetadataTransaction = async (
      changes,
      options,
    ) => {
      await originalCommitTransaction.call(app.catalog, changes, options);
      const signal = options?.signal;
      if (signal) {
        if (signal.aborted) {
          resolveRequestAborted();
        } else {
          signal.addEventListener('abort', resolveRequestAborted, {
            once: true,
          });
        }
      }
      resolveCommitFinished();
      await requestAborted;
    };

    const key = '0195f866-1234-7abc-8abc-123456789ac1';
    const path = '/v1/namespaces/analytics/tables/staged';
    const body = stringifyIcebergJson({
      requirements: [{ type: 'assert-create' }],
      updates,
    });
    const port = Number(new URL(app.base).port);
    const request = httpRequest(app.base + path, {
      method: 'POST',
      headers: {
        ...app.headers,
        'idempotency-key': key,
        'content-length': Buffer.byteLength(body),
      },
    }, (response) => response.resume());
    request.on('error', () => {});
    request.end(body);

    await commitFinished;
    request.destroy();
    await requestAborted;
    await executionFinished;
    app.catalog.commitTableMetadataTransaction = originalCommitTransaction;
    assert.equal(entries.size, 1);

    const replay = await fetch(`http://127.0.0.1:${port}${path}`, {
      method: 'POST',
      headers: { ...app.headers, 'idempotency-key': key },
      body,
    });
    assert.equal(replay.status, 200);
    assert.equal(
      (await replay.json()).metadata['table-uuid'],
      metadata['table-uuid'],
    );
  });

test('replays a successful idempotent drop after client disconnect',
  async (t) => {
    const entries = new Map();
    let releaseExecution;
    const executionFinished = new Promise((resolve) => {
      releaseExecution = resolve;
    });
    const store = {
      async run(request, execute) {
        const key = `${request.scope}:${request.key}`;
        const existing = entries.get(key);
        if (existing) {
          return existing.clone();
        }
        try {
          const response = await execute();
          if (response.status < 500) {
            entries.set(key, response.clone());
          }
          return response;
        } finally {
          releaseExecution();
        }
      },
    };
    const app = await startBackendServer({ idempotency: { store } });
    t.after(async () => {
      await app.server.close();
      await rm(app.directory, { recursive: true, force: true });
    });
    await createNamespace(app.base, app.headers, ['analytics']);
    const created = await fetch(`${app.base}/v1/namespaces/analytics/tables`, {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'events',
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      }),
    });
    assert.equal(created.status, 200);
    const originalListTableLocations = app.catalog.listTableLocations.bind(
      app.catalog,
    );
    let resolveRequestAborted;
    const requestAborted = new Promise((resolve) => {
      resolveRequestAborted = resolve;
    });
    app.catalog.listTableLocations = async (options) => {
      options?.signal?.addEventListener(
        'abort',
        resolveRequestAborted,
        { once: true },
      );
      return await originalListTableLocations(options);
    };
    let releaseDrop;
    const dropGate = new Promise((resolve) => {
      releaseDrop = resolve;
    });
    let resolveDropStarted;
    const dropStarted = new Promise((resolve) => {
      resolveDropStarted = resolve;
    });
    const originalSoftDelete = app.catalog.softDeleteTabular.bind(
      app.catalog,
    );
    app.catalog.softDeleteTabular = async (...args) => {
      resolveDropStarted();
      await dropGate;
      return await originalSoftDelete(...args);
    };

    const key = '0195f866-1234-7abc-8abc-123456789ab2';
    const path = '/v1/namespaces/analytics/tables/events';
    const port = Number(new URL(app.base).port);
    const request = httpRequest(app.base + path, {
      method: 'DELETE',
      headers: { ...app.headers, 'idempotency-key': key },
    }, (response) => response.resume());
    request.on('error', () => {});
    request.end();
    await dropStarted;
    request.destroy();
    await requestAborted;
    releaseDrop();
    await executionFinished;
    app.catalog.listTableLocations = originalListTableLocations;
    app.catalog.softDeleteTabular = originalSoftDelete;
    assert.equal(entries.size, 1);

    const replay = await fetch(`http://127.0.0.1:${port}${path}`, {
      method: 'DELETE',
      headers: { ...app.headers, 'idempotency-key': key },
    });
    assert.equal(replay.status, 204);
    assert.equal(entries.size, 1);
  });

test('continues keyset page tokens across catalog changes', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  for (const name of ['a', 'b', 'c']) {
    await createNamespace(app.base, app.headers, [name]);
  }

  const firstRequest = await fetch(
    `${app.base}/v1/namespaces?pageToken=&pageSize=1`,
    { headers: app.headers },
  );
  const first = await firstRequest.json();
  assert.deepEqual(first.namespaces, [['a']]);
  assert.ok(first['next-page-token']);

  await createNamespace(app.base, app.headers, ['0']);
  const dropped = await fetch(`${app.base}/v1/namespaces/b`, {
    method: 'DELETE',
    headers: app.headers,
  });
  assert.equal(dropped.status, 204);
  const secondUrl = new URL('/v1/namespaces', app.base);
  secondUrl.searchParams.set('pageToken', first['next-page-token']);
  secondUrl.searchParams.set('pageSize', '1');
  const secondRequest = await fetch(secondUrl, { headers: app.headers });
  const second = await secondRequest.json();
  assert.deepEqual(second.namespaces, [['c']]);
  assert.equal(second['next-page-token'], null);

  const initialAll = await fetch(`${app.base}/v1/namespaces`, {
    headers: app.headers,
  });
  const all = await initialAll.json();
  assert.equal(all.namespaces.length, 3);
  assert.equal(all['next-page-token'], null);
  const bounded = await fetch(`${app.base}/v1/namespaces?pageSize=1`, {
    headers: app.headers,
  });
  assert.deepEqual(await bounded.json(), all);
});

test('authorizes only the visible listing window with bounded concurrency', async (t) => {
  let reads = 0;
  let activeReads = 0;
  let maximumActiveReads = 0;
  const app = await startServer({
    authorize: async ({ action, resource }) => {
      if (action === 'read' && resource.kind === 'namespace') {
        reads += 1;
        activeReads += 1;
        maximumActiveReads = Math.max(maximumActiveReads, activeReads);
        await new Promise((resolve) => setTimeout(resolve, 1));
        activeReads -= 1;
      }
      return true;
    },
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  for (let index = 0; index < 30; index += 1) {
    await createNamespace(app.base, app.headers, [`namespace-${index}`]);
  }

  const response = await fetch(
    `${app.base}/v1/namespaces?pageToken=&pageSize=17`,
    {
      headers: app.headers,
    },
  );
  assert.equal(response.status, 200);
  const page = await response.json();
  assert.equal(page.namespaces.length, 17);
  assert.ok(page['next-page-token']);
  assert.equal(reads, 17);
  assert.ok(maximumActiveReads > 1);
  assert.ok(maximumActiveReads <= 16);
});

test('does not reveal namespace existence in unpaginated table listings', async (t) => {
  let hideNamespace = false;
  const app = await startServer({
    authorize: async ({ action, resource }) =>
      !(hideNamespace && action === 'read' &&
        (resource.kind === 'namespace' || resource.kind === 'table')),
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  await createNamespace(app.base, app.headers, ['analytics']);
  const created = await fetch(
    `${app.base}/v1/namespaces/analytics/tables`,
    {
      method: 'POST',
      headers: app.headers,
      body: JSON.stringify({
        name: 'events',
        location: join(app.warehouse, 'analytics', 'events'),
        schema: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
        },
      }),
    },
  );
  assert.equal(created.status, 200);

  hideNamespace = true;
  for (const suffix of ['', '?pageToken=&pageSize=1']) {
    const denied = await fetch(
      `${app.base}/v1/namespaces/analytics/tables${suffix}`,
      { headers: app.headers },
    );
    assert.equal(denied.status, 403);

    const missing = await fetch(
      `${app.base}/v1/namespaces/missing/tables${suffix}`,
      { headers: app.headers },
    );
    assert.equal(missing.status, denied.status);
  }
});

test('logs rejected requests with internal error details', async (t) => {
  const logs = [];
  const app = await startServer({
    authorize: async () => false,
    logger: (entry) => logs.push(entry),
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const denied = await fetch(`${app.base}/v1/namespaces`, {
    headers: app.headers,
  });
  assert.equal(denied.status, 403);
  assert.ok(logs.some((entry) =>
    entry.level === 'warn' && entry.status === 403 &&
    entry.errorName === 'HttpError' && entry.message &&
    entry.stack === undefined,
  ));
});

test('decodes percent-encoded spaces in path segments', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  await createNamespace(app.base, app.headers, ['my space']);
  const loaded = await fetch(`${app.base}/v1/namespaces/my%20space`, {
    headers: app.headers,
  });
  assert.equal(loaded.status, 200);
  assert.deepEqual((await loaded.json()).namespace, ['my space']);
});

test('scopes cached page snapshots to their catalog instance', async (t) => {
  const firstApp = await startServer();
  const secondApp = await startServer();
  t.after(async () => {
    await Promise.all([firstApp.server.close(), secondApp.server.close()]);
    await Promise.all([
      rm(firstApp.directory, { recursive: true, force: true }),
      rm(secondApp.directory, { recursive: true, force: true }),
    ]);
  });
  for (const name of ['a', 'b']) {
    await createNamespace(firstApp.base, firstApp.headers, [name]);
  }
  for (const name of ['c', 'd']) {
    await createNamespace(secondApp.base, secondApp.headers, [name]);
  }

  const firstPage = await fetch(
    `${firstApp.base}/v1/namespaces?pageToken=&pageSize=1`,
    { headers: firstApp.headers },
  ).then((response) => response.json());
  const continuedUrl = new URL('/v1/namespaces', secondApp.base);
  continuedUrl.searchParams.set('pageToken', firstPage['next-page-token']);
  continuedUrl.searchParams.set('pageSize', '1');
  const continued = await fetch(continuedUrl, { headers: secondApp.headers });
  assert.equal(continued.status, 400);
  assert.equal((await continued.json()).error.type, 'BadRequestException');
});

test('rejects a snapshot commit that points at another table before purge', async (t) => {
  const app = await startServer({ sql: { writeEnabled: true } });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  await createNamespace(app.base, app.headers, ['analytics']);
  const sql = async (query) => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({ query, mode: 'execute', namespace: ['analytics'] }),
  });
  assert.equal((await sql('CREATE TABLE attacker (id BIGINT)')).status, 200);
  assert.equal((await sql('CREATE TABLE victim (id BIGINT)')).status, 200);
  assert.equal((await sql('INSERT INTO victim VALUES (42)')).status, 200);

  const getTable = async (name) => {
    const response = await fetch(
      `${app.base}/v1/namespaces/analytics/tables/${name}`,
      { headers: app.headers },
    );
    assert.equal(response.status, 200);
    return parseIcebergJson(await response.text()).metadata;
  };
  const attacker = await getTable('attacker');
  const victim = await getTable('victim');
  const snapshot = victim.snapshots[0];
  assert.ok(snapshot);

  const forgedCommit = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/attacker`,
    {
      method: 'POST',
      headers: app.headers,
      body: stringifyIcebergJson({
        requirements: [{
          type: 'assert-table-uuid',
          uuid: attacker['table-uuid'],
        }],
        updates: [
          { action: 'add-snapshot', snapshot },
          {
            action: 'set-snapshot-ref',
            'ref-name': 'main',
            type: 'branch',
            'snapshot-id': snapshot['snapshot-id'],
          },
        ],
      }),
    },
  );
  assert.equal(forgedCommit.status, 403);
  assert.equal((await forgedCommit.json()).error.code, 403);

  const purge = await fetch(
    `${app.base}/v1/namespaces/analytics/tables/attacker?purgeRequested=true`,
    { method: 'DELETE', headers: app.headers },
  );
  assert.equal(purge.status, 204);
  const victimQuery = await fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify({
      query: 'SELECT * FROM victim',
      namespace: ['analytics'],
    }),
  });
  assert.equal(victimQuery.status, 200);
  assert.deepEqual(
    (await victimQuery.json()).rows,
    [[{ $type: 'bigint', value: '42' }]],
  );
});

test('drains oversized requests and keeps the connection usable', async (t) => {
  const app = await startServer({
    limits: { http: { maxRequestBodyBytes: 32 } },
  });
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  t.after(async () => {
    agent.destroy();
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const request = (path, method, body = '') =>
    new Promise((resolve, reject) => {
    const outgoing = httpRequest(new URL(path, app.base), {
      method,
      agent,
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
        ...(method === 'POST' && { 'content-length': Buffer.byteLength(body) }),
      },
    }, (response) => {
      const chunks = [];
      response.on('data', (chunk) => chunks.push(chunk));
      response.on('end', () => resolve({
        status: response.statusCode,
        body: Buffer.concat(chunks).toString('utf8'),
      }));
    });
    outgoing.once('error', reject);
    outgoing.end(body);
  });

  const oversized = await request(
    '/v1/namespaces',
    'POST',
    JSON.stringify({ namespace: ['a namespace that is too long'] }),
  );
  assert.equal(oversized.status, 413);

  const oversizedSql = await request(
    '/v1/sql',
    'POST',
    JSON.stringify({ query: `SELECT ${'x'.repeat(100)}` }),
  );
  assert.equal(oversizedSql.status, 413);

  const healthy = await request('/health', 'GET');
  assert.equal(healthy.status, 200);
});

test('rejects malformed SQL request shapes before query execution', async (t) => {
  const app = await startServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  const send = (body) => fetch(`${app.base}/v1/sql`, {
    method: 'POST',
    headers: app.headers,
    body: JSON.stringify(body),
  });

  const query = await send({ query: 'SELECT 1' });
  assert.equal(query.status, 200);
  assert.deepEqual((await query.json()).rows, [[1]]);

  const invalidRequests = [
    [[], 400],
    [{}, 400],
    [{ query: 'SELECT 1', mode: 'invalid' }, 400],
    [{ query: 'SELECT 1', mode: 'execute' }, 403],
    [{ query: 'SELECT 1', parameters: {} }, 400],
    [{ query: 'SELECT 1', namespace: 'analytics' }, 400],
    [{ query: 'SELECT 1', namespace: ['../analytics'] }, 400],
  ];
  for (const [body, status] of invalidRequests) {
    assert.equal((await send(body)).status, status);
  }
});

test('authorizes SQL catalog enumeration and streams the row cap', async (t) => {
  const app = await startServer({
    limits: { sql: { query: { maxResultRows: 1 } } },
    authorize: ({ resource }) =>
      resource.kind !== 'catalog',
  });
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });

  const query = (body, accept = 'application/json') => fetch(
    `${app.base}/v1/sql`,
    {
      method: 'POST',
      headers: { ...app.headers, accept },
      body: JSON.stringify(body),
    },
  );
  const names = await query({ query: 'SHOW NAMESPACES' });
  assert.equal(names.status, 403);
  assert.equal((await names.json()).error.sqlCode, 'ACCESS_DENIED');

  const date = await query({
    query: "SELECT DATE '2025-01-01' = $1 AS same",
    parameters: [{ $type: 'date', value: '2025-01-01' }],
  });
  assert.deepEqual((await date.json()).rows, [[true]]);

  const binary = await query({
    query: 'SELECT $1 = $2 AS same',
    parameters: [
      { $type: 'binary', base64: 'AQI=' },
      { $type: 'binary', base64: 'AQI=' },
    ],
  });
  assert.deepEqual((await binary.json()).rows, [[true]]);

  const syntaxError = await query({ query: 'SELECT (' });
  assert.equal(syntaxError.status, 400);
  const syntaxErrorBody = await syntaxError.json();
  assert.notEqual(syntaxErrorBody.error.sqlCode, 'INTERNAL_ERROR');
  assert.match(
    syntaxErrorBody.error.message,
    /^SQL syntax error(?: at line \d+, column \d+)?$/u,
  );

  const streamed = await query(
    { query: 'SELECT 1 AS value UNION ALL SELECT 2 AS value' },
    'application/x-ndjson',
  );
  assert.equal(streamed.status, 200);
  const frames = (await streamed.text()).trim().split('\n').map(JSON.parse);
  assert.equal(frames.filter((frame) => frame.type === 'row').length, 1);
  assert.equal(frames.at(-1).type, 'error');
  assert.equal(frames.at(-1).error.sqlCode, 'LIMIT_EXCEEDED');
});
