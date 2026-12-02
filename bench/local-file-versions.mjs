import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { localFileIO } from 'iceberg-typescript/storage';
import { localFileVersion } from '../dist/metadata/local-file-version.js';

function positiveInteger(value, label) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) {
    throw new TypeError(`${label} must be a positive safe integer`);
  }
  return number;
}

function median(values) {
  const sorted = [...values].sort((left, right) => left - right);
  return sorted[Math.floor(sorted.length / 2)] ?? 0;
}

async function recursiveVersions(directory) {
  const versions = new Map();
  for await (
    const file of localFileIO.listFiles(pathToFileURL(directory).href)
  ) {
    versions.set(file.path, {
      version: file.version,
      lastModifiedMs: file.lastModifiedMs,
    });
  }
  return versions;
}

async function batchedVersions(paths) {
  const versions = new Map();
  for (let offset = 0; offset < paths.length; offset += 64) {
    const batch = paths.slice(offset, offset + 64);
    const found = await Promise.all(batch.map((path) => localFileVersion(path)));
    for (let index = 0; index < batch.length; index += 1) {
      const path = batch[index];
      const version = found[index];
      if (path && version) {
        versions.set(path, version);
      }
    }
  }
  return versions;
}

function versionsMatch(recursive, direct) {
  if (recursive.size !== direct.size) {
    return false;
  }
  for (const [path, version] of recursive) {
    const directVersion = direct.get(path);
    if (directVersion?.version !== version.version ||
      directVersion.lastModifiedMs !== version.lastModifiedMs) {
      return false;
    }
  }
  return true;
}

const files = positiveInteger(process.argv[2] ?? '1000', 'files');
const rounds = positiveInteger(process.argv[3] ?? '7', 'rounds');
const directory = await mkdtemp(join(tmpdir(), 'iceberg-local-version-bench-'));
const paths = Array.from({ length: files }, (_, index) =>
  pathToFileURL(join(directory, `manifest-${String(index).padStart(8, '0')}`))
    .href);

try {
  await Promise.all(paths.map((path, index) =>
    writeFile(new URL(path), `manifest-${index}`)));
  const recursiveWarm = await recursiveVersions(directory);
  const directWarm = await batchedVersions(paths);
  if (!versionsMatch(recursiveWarm, directWarm)) {
    throw new Error('Local file version lookup returned inconsistent versions');
  }

  const recursiveSamples = [];
  const directSamples = [];
  for (let round = 0; round < rounds; round += 1) {
    const run = async (operation, samples) => {
      const started = performance.now();
      await operation();
      samples.push(performance.now() - started);
    };
    if (round % 2 === 0) {
      await run(() => recursiveVersions(directory), recursiveSamples);
      await run(() => batchedVersions(paths), directSamples);
    } else {
      await run(() => batchedVersions(paths), directSamples);
      await run(() => recursiveVersions(directory), recursiveSamples);
    }
  }

  console.log(JSON.stringify({
    files,
    rounds,
    versionsMatch: true,
    recursiveListMedianMs: +median(recursiveSamples).toFixed(2),
    batchedStatMedianMs: +median(directSamples).toFixed(2),
  }));
} finally {
  await rm(directory, { recursive: true, force: true });
}
