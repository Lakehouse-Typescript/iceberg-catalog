import test from 'node:test';
import {
  runLateDataBackfill,
} from '../shared-scenarios/05-late-data-backfill.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('05 idempotent daily aggregates with late data, corrections, and parallel backfills',
  async (t) => runLateDataBackfill(t, { startLakehouse }));
