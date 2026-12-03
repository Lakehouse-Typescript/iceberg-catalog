import test from 'node:test';
import {
  runMultiTableTransactions,
} from '../shared-scenarios/10-multi-table-transactions.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('10 reference: atomic multi-table checkout batches on Polaris', {
  skip: referenceSkip,
}, async (t) => runMultiTableTransactions(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
