import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import {
  icebergSink,
  isTableCommit,
  mapper,
  pointer,
  setup,
  startLakehouse,
  startProxy,
  test,
} from '../scenarios-stack-game-day/harness.mjs';

async function childCatalog(t) {
  let child;
  let port = 0;
  let storage;
  const start = async () => {
    child = fork(
      new URL('./catalog-child.mjs', import.meta.url),
      [...storage, String(port)],
      { execArgv: [] },
    );
    const address = await Promise.race([
      once(child, 'message').then(([message]) => message),
      once(child, 'exit').then(([code, signal]) => {
        throw new Error(
          `Catalog child exited before listening: ${code ?? signal}`,
        );
      }),
    ]);
    port = address.port;
    return address;
  };
  const stop = async (signal = 'SIGTERM') => {
    if (child?.exitCode === null && child.signalCode === null) {
      const ended = once(child, 'exit');
      child.kill(signal);
      await ended;
    }
  };
  t.after(() => stop());
  const lake = await startLakehouse(t, {
    createServer({ database, warehouse }) {
      storage = [database, warehouse];
      return { listen: start, close: stop };
    },
  });
  return {
    lake,
    restart: async () => {
      await stop('SIGKILL');
      await start();
    },
  };
}

test('408 SIGKILL after SQLite commits but before the sink receives an ACK preserves exact replay', async (t) => {
  const { lake, restart } = await childCatalog(t);
  const s = await setup(t, lake);
  const proxy = await startProxy(t, lake.base);
  const remote = await proxy.connect({
    properties: { 'rest.client.max-retries': '0' },
  });
  const gate = proxy.hold((info) => isTableCommit(info, 'events'));
  const records = [s.append(7), s.append(8, 1)];
  const pending = icebergSink(remote, s.id, s.topic.source(), mapper)
    .sink.processBatch(records)
    .then(
      () => true,
      () => false,
    );
  assert.equal((await Promise.race([gate.arrived, pending])).method, 'POST');
  assert.equal((await gate.release('lose-response')).status, 200);
  await restart();
  await pending;
  assert.deepEqual(await s.rows(), [[7n], [8n]]);
  const before = await pointer(s.catalog, s.id);
  const replay = await s.bind().sink.processBatch(records);
  assert.deepEqual(
    replay.safeOffsets,
    new Map([
      [0, 1n],
      [1, 1n],
    ]),
  );
  assert.equal(await pointer(s.catalog, s.id), before);
  await s.bind().sink.processBatch([s.append(9)]);
  assert.deepEqual(await s.rows(), [[7n], [9n], [8n]]);
});
