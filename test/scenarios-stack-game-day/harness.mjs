import assert from 'node:assert/strict';
import nodeTest from 'node:test';
import {
  Topic,
  bronzeSchema,
  icebergSink,
  pointer,
  startLakehouse,
  withEnvelope,
} from '../scenarios-bulletproof/bulletproof.mjs';

export * from '../scenarios-bulletproof/bulletproof.mjs';

export const schema = bronzeSchema([
  { name: 'amount', required: true, type: 'long' },
  { name: 'region', required: false, type: 'string' },
]);

export const mapper = withEnvelope(({ value }) => ({
  amount: BigInt(value.amount),
  region: value.region ?? null,
}));

export function test(name, run) {
  nodeTest(name, { timeout: 60_000 }, run);
}

export async function setup(t, lake) {
  lake ??= await startLakehouse(t);
  const catalog = await lake.connect();
  const namespace = ['game_day'];
  const sql = { namespace };
  await catalog.createNamespace(namespace);
  const create = async (name = 'events') => {
    const id = { namespace, name };
    await catalog.createTable(id, schema, { formatVersion: 2 });
    return id;
  };
  const id = await create();
  const topic = new Topic('events', 'cluster-a-events-v1', 3);
  return {
    lake,
    catalog,
    namespace,
    sql,
    id,
    topic,
    create,
    bind(source = topic.source(), map = mapper, options = {}) {
      return icebergSink(catalog, id, source, map, options);
    },
    append(amount, partition = 0, region = 'eu') {
      return topic.produce(partition, { amount, region });
    },
    rows(
      columns = 'amount',
      order = 'kafka_partition, kafka_offset, topic_identity',
      table = id.name,
    ) {
      return lake.rows(
        `SELECT ${columns} FROM ${table} ORDER BY ${order}`,
        sql,
      );
    },
    execute(query) {
      return lake.execute(query, sql);
    },
    async unchanged(operation, matcher, table = id) {
      const before = await pointer(catalog, table);
      await assert.rejects(operation, matcher);
      assert.equal(await pointer(catalog, table), before);
    },
  };
}
