// The same Polaris and Spark harness serves both reference test suites.
export * from '../scenarios-reference/reference-lakehouse.mjs';

import {
  startReferenceLakehouse as startSharedReferenceLakehouse,
} from '../scenarios-reference/reference-lakehouse.mjs';

export async function startReferenceLakehouse(t, options = {}) {
  return await startSharedReferenceLakehouse(t, {
    ...options,
    catalogPrefix: options.catalogPrefix ?? 'wf',
  });
}
