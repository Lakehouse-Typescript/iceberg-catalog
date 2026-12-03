import test from 'node:test';
import {
  runMultiTableTransactions,
} from '../shared-scenarios/10-multi-table-transactions.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('10 atomic multi-table checkout batches with transactions and requirements',
  async (t) => runMultiTableTransactions(t, { startLakehouse }));
