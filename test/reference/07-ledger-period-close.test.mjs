import test from 'node:test';
import {
  runLedgerPeriodClose,
} from '../shared-scenarios/07-ledger-period-close.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('07 reference: general ledger close on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runLedgerPeriodClose(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
