import test from 'node:test';
import {
  runEcommerceMedallion,
} from '../shared-scenarios/01-ecommerce-medallion.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('01 e-commerce medallion pipeline: bronze ingest, silver dedup, gold revenue mart',
  async (t) => runEcommerceMedallion(t, { startLakehouse }));
