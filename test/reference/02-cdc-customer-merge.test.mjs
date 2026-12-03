import test from 'node:test';
import {
  runCdcCustomerMerge,
} from '../shared-scenarios/02-cdc-customer-merge.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('02 reference: CDC into a customer dimension on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runCdcCustomerMerge(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
