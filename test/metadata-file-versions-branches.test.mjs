import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import {
  canonicalStoragePath,
  currentFileVersions,
} from '../dist/metadata/validation-support.js';
import { localFileVersion } from '../dist/metadata/local-file-version.js';

const root = 'file:///warehouse/tenant/events';
const withinRoot = async () => true;

test('returns local versions only for existing files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-local-version-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const filePath = join(directory, 'manifest.avro');
  await writeFile(filePath, 'manifest');

  const version = await localFileVersion(filePath);
  assert.ok(version?.version);
  assert.equal(
    (await localFileVersion(pathToFileURL(filePath).href))?.version,
    version.version,
  );
  assert.equal(await localFileVersion(directory), undefined);
  assert.equal(await localFileVersion(join(directory, 'missing')), undefined);
  assert.equal(await localFileVersion(join(filePath, 'missing')), undefined);
  await assert.rejects(localFileVersion(`${filePath}\0invalid`), TypeError);

  const beforeLookup = new AbortController();
  const beforeReason = new Error('canceled before file lookup');
  beforeLookup.abort(beforeReason);
  await assert.rejects(
    localFileVersion(filePath, beforeLookup.signal),
    (error) => error === beforeReason,
  );

  const duringLookup = new AbortController();
  const duringReason = new Error('canceled during file lookup');
  const pendingVersion = localFileVersion(filePath, duringLookup.signal);
  queueMicrotask(() => duringLookup.abort(duringReason));
  await assert.rejects(pendingVersion, (error) => error === duringReason);
});

test('reads file versions directly and deduplicates canonical paths', async () => {
  const path = `${root}/metadata/manifest.avro`;
  const versions = await currentFileVersions({
    async getFileVersion(receivedPath) {
      assert.equal(receivedPath, path);
      return { version: 'etag:one', lastModifiedMs: 12 };
    },
  }, root, [path, '/warehouse/tenant/events/metadata/manifest.avro'],
  undefined, withinRoot);

  assert.deepEqual([...versions.values()], [{
    path: canonicalStoragePath(path),
    version: 'etag:one',
    lastModifiedMs: 12,
  }]);
  assert.deepEqual(
    await currentFileVersions({}, root, [], undefined, withinRoot),
    new Map(),
  );
  assert.equal(
    await currentFileVersions({}, root, ['::::'], undefined, withinRoot),
    undefined,
  );
});

test('uses content hashes when storage has no version API or listings', async () => {
  const path = `${root}/metadata/manifest.avro`;
  const bytes = Buffer.from('manifest-content');
  const reads = [];
  const versions = await currentFileVersions({
    async read(receivedPath) {
      reads.push(receivedPath);
      return bytes;
    },
  }, root, [path], undefined, withinRoot);

  assert.deepEqual(reads, [path]);
  assert.equal(versions.get(canonicalStoragePath(path)).lastModifiedMs, 0);
  assert.match(
    versions.get(canonicalStoragePath(path)).version,
    /^content:/u,
  );
});

test('lists versions in bounded directory batches and rejects incomplete entries',
  async () => {
    const paths = Array.from({ length: 4 }, (_, index) =>
      `${root}/metadata/partition-${index}/manifest.avro`);
    const listedDirectories = [];
    const fileIO = {
      async *listFiles(directory) {
        listedDirectories.push(directory);
        const listedPath = `${directory.replace(/\/?$/u, '/')}` +
          'manifest.avro';
        const path = paths.find((candidate) => candidate === listedPath);
        yield {
          path: `${directory.replace(/\/?$/u, '/')}unlisted.avro`,
          version: 'etag:unlisted',
          lastModifiedMs: 2,
        };
        if (path) {
          yield {
            path,
            version: `etag:${path}`,
            lastModifiedMs: 7,
          };
        }
      },
    };

    const versions = await currentFileVersions(
      fileIO,
      root,
      paths,
      undefined,
      withinRoot,
    );
    assert.equal(versions.size, 4);
    assert.equal(listedDirectories.length, 4);

    const incompleteBatch = await currentFileVersions({
      async *listFiles(directory) {
        const listedPath = `${directory.replace(/\/?$/u, '/')}` +
          'manifest.avro';
        const path = paths.find((candidate) => candidate === listedPath);
        if (path === paths[3]) {
          yield { path, version: '', lastModifiedMs: 0 };
        } else if (path) {
          yield { path, version: 'etag:listed', lastModifiedMs: 0 };
        }
      },
    }, root, paths, undefined, withinRoot);
    assert.equal(incompleteBatch, undefined);

    const incomplete = await currentFileVersions({
      async *listFiles() {
        yield {
          path: paths[0],
          version: '',
          lastModifiedMs: Number.NaN,
        };
      },
    }, root, [paths[0]], undefined, withinRoot);
    assert.equal(incomplete, undefined);

    const missing = await currentFileVersions({
      async *listFiles() {
        yield await Promise.reject(new Error('listing unavailable'));
      },
    }, root, [paths[0]], undefined, withinRoot);
    assert.equal(missing, undefined);
  },
);

test('flushes direct reads at the path batch limit and handles failed reads',
  async () => {
    const paths = Array.from({ length: 65 }, (_, index) =>
      `${root}/metadata/manifest-${index}.avro`);
    let versionReads = 0;
    const versions = await currentFileVersions({
      async getFileVersion() {
        versionReads += 1;
        return {
          version: `etag:${versionReads}`,
          lastModifiedMs: versionReads,
        };
      },
    }, root, paths, undefined, withinRoot);
    assert.equal(versions.size, 65);
    assert.equal(versionReads, 65);

    const invalid = await currentFileVersions({
      async getFileVersion() {
        return undefined;
      },
    }, root, paths.slice(0, 1), undefined, withinRoot);
    assert.equal(invalid, undefined);

    const invalidPathBatch = await currentFileVersions({
      async getFileVersion(receivedPath) {
        return receivedPath === paths[0]
          ? undefined
          : { version: 'etag:valid', lastModifiedMs: 0 };
      },
    }, root, paths.slice(0, 64), undefined, withinRoot);
    assert.equal(invalidPathBatch, undefined);

    const rejected = await currentFileVersions({
      async getFileVersion() {
        throw new Error('version read failed');
      },
    }, root, paths.slice(0, 1), undefined, withinRoot);
    assert.equal(rejected, undefined);
  },
);

test('propagates cancellation raised during a version lookup', async () => {
  const path = `${root}/metadata/manifest.avro`;
  const controller = new AbortController();
  const reason = new Error('validation canceled');
  await assert.rejects(
    currentFileVersions({
      async getFileVersion() {
        controller.abort(reason);
        throw new Error('storage stopped');
      },
    }, root, [path], controller.signal, withinRoot),
    (error) => error === reason,
  );
});

test('propagates cancellation raised during a directory listing', async () => {
  const path = `${root}/metadata/partition/manifest.avro`;
  const controller = new AbortController();
  const reason = new Error('listing canceled');
  await assert.rejects(
    currentFileVersions({
      async *listFiles() {
        controller.abort(reason);
        yield await Promise.reject(new Error('storage stopped'));
      },
    }, root, [path], controller.signal, withinRoot),
    (error) => error === reason,
  );
});
