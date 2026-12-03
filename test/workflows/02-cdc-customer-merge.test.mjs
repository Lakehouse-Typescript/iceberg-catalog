import test from 'node:test';
import {
  runCdcCustomerMerge,
} from '../shared-scenarios/02-cdc-customer-merge.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('02 CDC upserts into a customer dimension with MERGE, watermarks, and time travel',
  async (t) => runCdcCustomerMerge(t, { startLakehouse }));
