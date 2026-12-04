import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { readViewMetadata } from '../dist/catalog/rest/view-response.js';
import { registerView } from
  '../dist/catalog/rest/namespace-view-registration.js';
import {
  stringifyIcebergJson,
  viewCommitMetadata,
} from './server/support.mjs';

test('loads view metadata when the file size API is unavailable', async () => {
  const metadata = viewCommitMetadata();
  const bytes = Buffer.from(stringifyIcebergJson(metadata));
  const loaded = await readViewMetadata({
    options: {
      fileIO: {
        async read() {
          return bytes;
        },
      },
    },
    signal: new AbortController().signal,
  }, 'file:///warehouse/views/metadata.json');

  assert.equal(loaded['view-uuid'], metadata['view-uuid']);
});

test('uses local file IO when the server has no custom file IO', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-view-metadata-'));
  try {
    const metadata = viewCommitMetadata();
    const filename = join(directory, 'view.metadata.json');
    await writeFile(filename, stringifyIcebergJson(metadata));
    const loaded = await readViewMetadata({
      options: {},
      signal: new AbortController().signal,
    }, pathToFileURL(filename).href);
    assert.equal(loaded['view-uuid'], metadata['view-uuid']);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('maps a missing local view metadata file to no-such-view', async () => {
  const filename = join(tmpdir(), 'iceberg-missing-view-metadata.json');
  await assert.rejects(readViewMetadata({
    options: {},
    signal: new AbortController().signal,
  }, pathToFileURL(filename).href), {
    status: 404,
    errorType: 'NoSuchViewException',
  });
});

test('rejects oversized view metadata before reading it', async () => {
  let read = false;
  await assert.rejects(readViewMetadata({
    options: {
      fileIO: {
        async size() {
          return 64n * 1024n * 1024n + 1n;
        },
        async read() {
          read = true;
          return Buffer.alloc(0);
        },
      },
    },
    signal: new AbortController().signal,
  }, 'file:///warehouse/views/large.metadata.json'), {
    status: 413,
    errorType: 'PayloadTooLargeException',
  });
  assert.equal(read, false);
});

test('reports unsupported view registration on catalogs without view support',
  async () => {
    await assert.rejects(
      registerView({ options: { catalog: {} } }, ['analytics']),
      { status: 404, errorType: 'NotFoundException' },
    );
  },
);
