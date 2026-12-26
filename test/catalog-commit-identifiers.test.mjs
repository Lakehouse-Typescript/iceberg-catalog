import assert from 'node:assert/strict';
import { rm } from 'node:fs/promises';
import test from 'node:test';
import {
  createNamespace,
  initialViewVersion,
  startBackendServer,
  stringifyIcebergJson,
  viewSchema,
} from './server/support.mjs';

const namespace = ['analytics', 'west'];
const name = 'daily sales';
const updates = [{ action: 'set-properties', updates: { owner: 'new' } }];

async function setup(t, kind) {
  const app = await startBackendServer();
  t.after(async () => {
    await app.server.close();
    await rm(app.directory, { recursive: true, force: true });
  });
  for (const parts of [['analytics'], namespace]) {
    const created = await createNamespace(app.base, app.headers, parts);
    assert.equal(created.status, 200, await created.text());
  }
  const base = `${app.base}/v1/namespaces/analytics%1Fwest/${kind}`;
  const post = (url, body) => fetch(url, {
    method: 'POST',
    headers: app.headers,
    body: stringifyIcebergJson(body),
  });
  const created = await post(base, {
    name,
    schema: viewSchema,
    properties: { owner: 'original' },
    ...(kind === 'views' && { 'view-version': initialViewVersion }),
  });
  assert.equal(created.status, 200);
  const original = await created.json();
  const url = `${base}/${encodeURIComponent(name)}`;
  return {
    original,
    commit: (body) => post(url, body),
    load: () => fetch(url, { headers: app.headers }).then((r) => r.json()),
  };
}

for (const kind of ['tables', 'views']) {
  test(`checks the optional commit identifier for ${kind}`, async (t) => {
    const { commit, load, original } = await setup(t, kind);
    for (const identifier of [
      { namespace, name: 'other' },
      { namespace: ['analytics', 'east'], name },
      { namespace: ['analytics.west'], name },
      { namespace, name: 'daily%20sales' },
      { namespace, name: 'Daily Sales' },
      { namespace },
      { namespace: 'analytics.west', name },
      null,
    ]) {
      const response = await commit({ identifier, requirements: [], updates });
      assert.equal(response.status, 400, JSON.stringify(identifier));
      assert.equal((await response.json()).error.type, 'BadRequestException');
    }
    const current = await load();
    assert.equal(current['metadata-location'], original['metadata-location']);
    assert.equal(current.metadata.properties.owner, 'original');

    const matched = await commit({
      identifier: { namespace, name }, requirements: [], updates,
    });
    assert.equal(matched.status, 200);
    assert.equal((await matched.json()).metadata.properties.owner, 'new');
    const omitted = await commit({ requirements: [], updates: [] });
    assert.equal(omitted.status, 200, await omitted.text());
  });
}

test('only view commits may omit requirements', async (t) => {
  const table = await setup(t, 'tables');
  const view = await setup(t, 'views');
  assert.equal((await table.commit({ updates })).status, 400);
  const malformed = await view.commit({ requirements: null, updates });
  assert.equal(malformed.status, 400);
  assert.equal((await view.commit({ requirements: [] })).status, 400);
  const changed = await view.commit({ updates });
  assert.equal(changed.status, 200);
  assert.equal((await view.load()).metadata.properties.owner, 'new');
});
