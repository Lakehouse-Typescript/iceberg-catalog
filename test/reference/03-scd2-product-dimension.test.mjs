import test from 'node:test';
import {
  runScd2ProductDimension,
} from '../shared-scenarios/03-scd2-product-dimension.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('03 reference: SCD type 2 dimension on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runScd2ProductDimension(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
