export {
  assertTableFilesWithin,
  assertWritePathsWithin,
  resolveWritePathProperties,
  validateAndResolveWritePathProperties,
  scopedPurgeFileIO,
  scopedTableReadFileIO,
  validateIndexedTableStorageLocation,
  validateTableStorageLocations,
} from './path-guard.js';
export { createTableMetadataValidator } from './validation.js';
export type { TableMetadataValidator } from './validation.js';
