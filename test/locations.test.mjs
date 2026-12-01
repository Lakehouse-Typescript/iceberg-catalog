import assert from 'node:assert/strict';
import { mkdtemp, mkdir, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  isLocationWithin,
  namespaceLocationFor,
  tableLocationFor,
} from '../dist/catalog/locations.js';

test('resolves missing local path segments in order', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    assert.equal(
      await isLocationWithin(
        warehouse,
        join(warehouse, 'namespace', 'table'),
        true,
      ),
      true,
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('blocks local symlinks that lead outside the warehouse', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-location-'));
  try {
    const warehouse = join(directory, 'warehouse');
    const outside = join(directory, 'outside');
    await mkdir(warehouse);
    await mkdir(outside);
    await symlink(outside, join(warehouse, 'escape'));
    assert.equal(
      await isLocationWithin(
        warehouse,
        join(warehouse, 'escape', 'table'),
        true,
      ),
      false,
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('encodes identifiers into local warehouse locations', () => {
  const namespaceLocation = namespaceLocationFor(
    '/warehouse',
    ['tenant one'],
  );
  const location = tableLocationFor(namespaceLocation, 'events+daily');
  assert.equal(
    location,
    'file:///warehouse/tenant%20one/table-events+daily',
  );
});
