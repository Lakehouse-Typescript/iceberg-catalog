import test from 'node:test';
import {
  runLateDataBackfill,
} from '../shared-scenarios/05-late-data-backfill.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('05 reference: late data backfill on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runLateDataBackfill(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
