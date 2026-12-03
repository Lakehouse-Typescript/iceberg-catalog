import test from 'node:test';
import {
  runEcommerceMedallion,
} from '../shared-scenarios/01-ecommerce-medallion.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('01 reference: e-commerce medallion pipeline on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runEcommerceMedallion(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
