import test from 'node:test';
import {
  runAnalyticsSqlDeepDive,
} from '../shared-scenarios/28-analytics-sql-deep-dive.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('28 analytics SQL deep dive: sessions, streaks, windows, rollups, hierarchies',
  async (t) => runAnalyticsSqlDeepDive(t, { startLakehouse }));
