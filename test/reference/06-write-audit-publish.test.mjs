import test from 'node:test';
import {
  runWriteAuditPublish,
} from '../shared-scenarios/06-write-audit-publish.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('06 reference: write-audit-publish on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runWriteAuditPublish(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
