import type { IcebergCatalogBackend } from '../types.js';
import {
  assertTableLocationWithinNamespace,
} from '../locations.js';
import { assertWritePathsWithin } from '../../metadata/guard.js';

export async function ensureSelectedLocation(
  backend: IcebergCatalogBackend,
  namespaceLocation: string,
  selectedLocation: string,
  expectedLocation: string,
  properties: Record<string, string> | undefined,
): Promise<void> {
  if (selectedLocation === expectedLocation) {
    return;
  }
  await assertTableLocationWithinNamespace(
    backend.warehouse,
    namespaceLocation,
    selectedLocation,
  );
  await assertWritePathsWithin(selectedLocation, properties);
}

