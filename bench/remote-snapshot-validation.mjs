import { performance } from 'node:perf_hooks';
import { createMetadata } from 'iceberg-typescript/metadata';
import {
  encodeManifest,
  encodeManifestList,
  ManifestContent,
} from 'iceberg-typescript/manifests';
import { createTableMetadataValidator } from
  '../dist/metadata/guard.js';
import { remoteValidationCacheFreshnessMs } from
  '../dist/metadata/validation-support.js';

function positiveInteger(value, label, fallback) {
  const parsed = Number(value ?? fallback);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > 100_000) {
    throw new TypeError(`${label} must be an integer from 1 to 100000`);
  }
  return parsed;
}

const snapshots = positiveInteger(process.argv[2], 'snapshots', 1_000);
const manifestsPerSnapshot = positiveInteger(
  process.argv[3],
  'manifests per snapshot',
  3,
);
const root = 's3://bench/warehouse/analytics/events';
const metadata = createMetadata(root, {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: false, type: 'long' }],
}, { formatVersion: 2 });
const objects = new Map();
const schema = metadata.schemas[0];
const spec = metadata['partition-specs'][0];
if (!schema || !spec) {
  throw new Error('Could not create the snapshot benchmark table layout');
}

for (let index = 1; index <= snapshots; index += 1) {
  const snapshotId = BigInt(index);
  const sequence = BigInt(index);
  const manifests = [];
  for (let manifestIndex = 0; manifestIndex < manifestsPerSnapshot;
    manifestIndex += 1) {
    const manifestPath = `${root}/metadata/manifest-${index}-` +
      `${manifestIndex}.avro`;
    const manifestBytes = encodeManifest({
      version: 2,
      schema,
      spec,
      content: ManifestContent.Data,
      sequenceNumber: sequence,
    }, []);
    objects.set(manifestPath, manifestBytes);
    manifests.push({
      path: manifestPath,
      length: BigInt(manifestBytes.byteLength),
      partitionSpecId: 0,
      content: ManifestContent.Data,
      sequenceNumber: sequence,
      minSequenceNumber: sequence,
      snapshotId,
      addedFilesCount: 0,
      existingFilesCount: 0,
      deletedFilesCount: 0,
      addedRowsCount: 0n,
      existingRowsCount: 0n,
      deletedRowsCount: 0n,
      partitions: null,
      keyMetadata: null,
      firstRowId: null,
    });
  }
  const manifestList = `${root}/metadata/snap-${index}.avro`;
  objects.set(manifestList, encodeManifestList(
    2,
    snapshotId,
    index === 1 ? undefined : snapshotId - 1n,
    sequence,
    manifests,
  ));
  metadata.snapshots.push({
    'snapshot-id': snapshotId,
    ...(index > 1 && { 'parent-snapshot-id': snapshotId - 1n }),
    'sequence-number': sequence,
    'timestamp-ms': index,
    'manifest-list': manifestList,
    'schema-id': 0,
    summary: { operation: 'append' },
  });
}

metadata['last-sequence-number'] = BigInt(snapshots);
metadata['current-snapshot-id'] = BigInt(snapshots);
metadata['snapshot-log'] = metadata.snapshots.map((snapshot) => ({
  'timestamp-ms': snapshot['timestamp-ms'],
  'snapshot-id': snapshot['snapshot-id'],
}));

let objectReads = 0;
let versionChecks = 0;
const fileIO = {
  async read(path, signal) {
    signal?.throwIfAborted();
    objectReads += 1;
    const bytes = objects.get(path);
    if (!bytes) {
      throw new Error(`Benchmark object is missing: ${path}`);
    }
    return bytes;
  },
  async getFileVersion(path, signal) {
    signal?.throwIfAborted();
    versionChecks += 1;
    if (!objects.has(path)) {
      throw new Error(`Benchmark object is missing: ${path}`);
    }
    return { version: `etag:${path}`, lastModifiedMs: 1 };
  },
};
const validator = createTableMetadataValidator('s3://bench/warehouse', fileIO);
const identifier = { namespace: ['analytics'], name: 'events' };
const table = {
  metadata,
  metadataLocation: `${root}/metadata/v1.metadata.json`,
};
const originalNow = performance.now.bind(performance);
let clockOffsetMs = 0;
performance.now = () => originalNow() + clockOffsetMs;

async function measureValidation() {
  const readsBefore = objectReads;
  const checksBefore = versionChecks;
  const started = originalNow();
  await validator(identifier, table);
  return {
    durationMs: Number((originalNow() - started).toFixed(2)),
    objectReads: objectReads - readsBefore,
    versionChecks: versionChecks - checksBefore,
  };
}

try {
  const cold = await measureValidation();
  const warm = await measureValidation();
  const warmSamples = [];
  for (let index = 0; index < 15; index += 1) {
    warmSamples.push(await measureValidation());
  }
  const warmDurations = warmSamples.map(({ durationMs }) => durationMs)
    .sort((left, right) => left - right);
  clockOffsetMs = remoteValidationCacheFreshnessMs + 1;
  const afterExpiry = await measureValidation();
  console.log(JSON.stringify({
    measurement: 'synthetic remote snapshot validation',
    snapshots,
    manifestsPerSnapshot,
    freshnessWindowMs: remoteValidationCacheFreshnessMs,
    expiryAdvanceMs: clockOffsetMs,
    cold,
    warm,
    warmRepeated: {
      samples: warmSamples.length,
      medianMs: warmDurations[Math.floor(warmDurations.length / 2)],
      p95Ms: warmDurations[Math.ceil(warmDurations.length * 0.95) - 1],
      objectReads: warmSamples.reduce((sum, sample) => sum + sample.objectReads, 0),
      versionChecks: warmSamples.reduce((sum, sample) => sum + sample.versionChecks, 0),
    },
    afterExpiry,
    remoteObjectStoreLatencyMeasured: false,
  }));
} finally {
  validator.dispose?.();
  delete performance.now;
}
