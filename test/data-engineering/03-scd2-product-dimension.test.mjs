import test from 'node:test';
import {
  runScd2ProductDimension,
} from '../shared-scenarios/03-scd2-product-dimension.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('03 SCD type 2 product dimension with atomic transactions and point-in-time joins',
  async (t) => runScd2ProductDimension(t, { startLakehouse }));
