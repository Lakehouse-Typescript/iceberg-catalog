import test from 'node:test';
import {
  runLedgerPeriodClose,
} from '../shared-scenarios/07-ledger-period-close.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('07 general ledger close: exact decimals, close tags, restatement, and audit',
  async (t) => runLedgerPeriodClose(t, { startLakehouse }));
