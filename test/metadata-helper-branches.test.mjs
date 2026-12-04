import assert from 'node:assert/strict';
import test from 'node:test';
import {
  resolveTableLocation,
} from '../dist/catalog/locations.js';
import {
  runWithCatalogChangeEventContext,
} from '../dist/catalog/server/change-event-context.js';
import {
  coalesceMetadataValidation,
} from '../dist/metadata/validation-flight.js';
import {
  referencedMetadataPaths,
} from '../dist/metadata/validation-support.js';
import {
  canonicalStoragePath,
  snapshotManifestRoots,
} from '../dist/metadata/validation-paths.js';
import {
  stableBatchDependencies,
} from '../dist/metadata/validation-stability.js';

test('selects only string snapshot manifest roots', () => {
  const root = 'file:///warehouse/tenant-a/events';
  const batch = {
    key: 'batch',
    snapshots: [
      {
        'manifest-list': 'metadata/list.avro',
        'root-manifest': 'metadata/root.avro',
        manifests: ['metadata/one.avro', undefined, 7],
      },
      {
        'manifest-list': null,
        'root-manifest': 8,
        manifests: null,
      },
    ],
  };

  assert.deepEqual(
    [...snapshotManifestRoots(batch, root)],
    [
      resolveTableLocation(root, 'metadata/list.avro'),
      resolveTableLocation(root, 'metadata/root.avro'),
      resolveTableLocation(root, 'metadata/one.avro'),
    ],
  );
});

test('collects referenced metadata and statistics paths safely', () => {
  assert.deepEqual(
    [...referencedMetadataPaths({
      'metadata-log': [
        { 'metadata-file': 'metadata/v1.metadata.json' },
      ],
      statistics: [
        { 'statistics-path': 'metadata/stats-1.puffin' },
        null,
        [],
        { 'statistics-path': 7 },
      ],
      'partition-statistics': [
        { 'statistics-path': 'metadata/partition-stats.puffin' },
        { 'statistics-path': null },
      ],
    })],
    [
      'metadata/v1.metadata.json',
      'metadata/stats-1.puffin',
      'metadata/partition-stats.puffin',
    ],
  );
  assert.deepEqual(
    [...referencedMetadataPaths({
      'metadata-log': undefined,
      statistics: null,
      'partition-statistics': {},
    })],
    [],
  );
});

test('coalesces work and detaches canceled validation waiters', async () => {
  const flights = new Map();
  let resolveWork;
  const work = new Promise((resolve) => {
    resolveWork = resolve;
  });
  const signals = [];
  const validate = async (signal) => {
    signals.push(signal);
    await work;
  };

  const first = coalesceMetadataValidation(flights, 'shared', validate);
  const second = coalesceMetadataValidation(flights, 'shared', validate);
  assert.equal(signals.length, 1);
  resolveWork();
  await Promise.all([first, second]);
  assert.equal(flights.size, 0);

  const signaledFlights = new Map();
  const caller = new AbortController();
  let resolveSignaledWork;
  const signaledWork = new Promise((resolve) => {
    resolveSignaledWork = resolve;
  });
  const signaled = coalesceMetadataValidation(
    signaledFlights,
    'signaled',
    async () => await signaledWork,
    caller.signal,
  );
  resolveSignaledWork();
  await signaled;
  assert.equal(signaledFlights.size, 0);

  const pendingFlights = new Map();
  let internalSignal;
  const parent = new AbortController();
  const canceled = coalesceMetadataValidation(
    pendingFlights,
    'canceled',
    (signal) => new Promise((resolve, reject) => {
      internalSignal = signal;
      signal.addEventListener('abort', () => reject(signal.reason), {
        once: true,
      });
      void resolve;
    }),
    parent.signal,
  );
  const reason = new Error('caller canceled');
  parent.abort(reason);
  await assert.rejects(canceled, (error) => error === reason);
  assert.equal(internalSignal.aborted, true);
  assert.equal(pendingFlights.size, 0);
});

test('preserves replacement flights and rejects callers with pre-aborted signals', async () => {
  const flights = new Map();
  const replacement = {
    controller: new AbortController(),
    waiters: 0,
    settled: true,
    promise: Promise.resolve(),
  };
  const controller = new AbortController();
  const reason = new Error('caller canceled');
  const canceled = coalesceMetadataValidation(
    flights,
    'replace',
    (signal) => new Promise((resolve, reject) => {
      queueMicrotask(() => flights.set('replace', replacement));
      signal.addEventListener('abort', () => reject(signal.reason), {
        once: true,
      });
      void resolve;
    }),
    controller.signal,
  );
  await Promise.resolve();
  assert.equal(flights.get('replace'), replacement);
  controller.abort(reason);
  await assert.rejects(canceled, (error) => error === reason);
  assert.equal(flights.get('replace'), replacement);

  const preAbortedFlights = new Map();
  const preAborted = new AbortController();
  const preAbortedReason = new Error('already canceled');
  preAborted.abort(preAbortedReason);
  await assert.rejects(
    coalesceMetadataValidation(
      preAbortedFlights,
      'pre-aborted',
      async () => {},
      preAborted.signal,
    ),
    (error) => error === preAbortedReason,
  );
  assert.equal(preAbortedFlights.size, 0);
});

test('accepts only stable snapshot dependency versions', () => {
  const paths = ['/warehouse/z', '/warehouse/a', '/warehouse/m'];
  const canonical = paths.map(canonicalStoragePath);
  const dependencies = paths.map((path, index) => ({
    path: canonicalStoragePath(path),
    version: `version-${index}`,
    lastModifiedMs: index,
  }));
  const versions = new Map(
    canonical.map((path, index) => [path, dependencies[index]]),
  );

  assert.deepEqual(
    stableBatchDependencies(new Set(), undefined, undefined),
    [],
  );
  assert.equal(
    stableBatchDependencies(new Set([paths[0]]), undefined, undefined),
    undefined,
  );
  assert.deepEqual(
    stableBatchDependencies(new Set(paths), versions, undefined),
    [...dependencies].sort((left, right) => {
      if (left.path < right.path) {
        return -1;
      }
      return left.path > right.path ? 1 : 0;
    }),
  );
  const duplicateDependencyPath = {
    path: 'duplicate',
    version: 'duplicate-version',
    lastModifiedMs: 0,
  };
  assert.equal(
    stableBatchDependencies(
      new Set(paths.slice(0, 2)),
      new Map([
        [canonical[0], duplicateDependencyPath],
        [canonical[1], duplicateDependencyPath],
      ]),
      undefined,
    )?.length,
    2,
  );

  const missingVersion = new Map(versions);
  missingVersion.delete(canonical[0]);
  assert.equal(
    stableBatchDependencies(new Set(paths), missingVersion, undefined),
    undefined,
  );

  const before = new Map(versions);
  assert.ok(stableBatchDependencies(new Set(paths), versions, before));
  before.set(canonical[0], {
    ...dependencies[0],
    version: 'changed',
  });
  assert.equal(
    stableBatchDependencies(new Set(paths), versions, before),
    undefined,
  );
  before.set(canonical[0], {
    ...dependencies[0],
    lastModifiedMs: 99,
  });
  assert.equal(
    stableBatchDependencies(new Set(paths), versions, before),
    undefined,
  );

  const contentPath = canonical[0];
  const contentVersion = dependencies[0];
  const observed = new Map([[contentPath, {
    ...contentVersion,
    version: 'content:sha256:abc',
  }]]);
  const contentVersions = new Map([[contentPath, {
    ...contentVersion,
    version: 'content:sha256:abc',
  }]]);
  assert.ok(stableBatchDependencies(
    new Set([paths[0]]),
    contentVersions,
    undefined,
    observed,
  ));
  contentVersions.set(contentPath, contentVersion);
  assert.equal(
    stableBatchDependencies(
      new Set([paths[0]]),
      contentVersions,
      undefined,
      observed,
    ),
    undefined,
  );

  const stableObservedVersions = new Map([[contentPath, {
    ...contentVersion,
    version: 'etag:stable',
  }]]);
  const stableVersions = new Map([[contentPath, {
    ...contentVersion,
    version: 'etag:stable',
  }]]);
  assert.ok(stableBatchDependencies(
    new Set([paths[0]]),
    stableVersions,
    undefined,
    stableObservedVersions,
  ));
  stableObservedVersions.set(contentPath, {
    ...stableObservedVersions.get(contentPath),
    version: 'unstable-during-validation',
  });
  assert.equal(
    stableBatchDependencies(
      new Set([paths[0]]),
      stableVersions,
      undefined,
      stableObservedVersions,
    ),
    undefined,
  );
  stableObservedVersions.set(contentPath, {
    ...stableObservedVersions.get(contentPath),
    version: 'etag:stable',
    lastModifiedMs: 99,
  });
  assert.equal(
    stableBatchDependencies(
      new Set([paths[0]]),
      stableVersions,
      undefined,
      stableObservedVersions,
    ),
    undefined,
  );
});

test('runs change events for mutations and skips safe request methods', async () => {
  const calls = [];
  const context = (method) => ({
    principal: { id: 'principal' },
    request: { id: 'request', method, path: '/v1/tables' },
  });

  for (const method of ['GET', 'HEAD', 'OPTIONS']) {
    const value = await runWithCatalogChangeEventContext(
      context(method),
      async () => {
        calls.push(method);
        return method;
      },
    );
    assert.equal(value, method);
  }
  const mutation = await runWithCatalogChangeEventContext(
    context('POST'),
    async () => {
      calls.push('POST');
      return 'created';
    },
  );

  assert.equal(mutation, 'created');
  assert.deepEqual(calls, ['GET', 'HEAD', 'OPTIONS', 'POST']);
});
