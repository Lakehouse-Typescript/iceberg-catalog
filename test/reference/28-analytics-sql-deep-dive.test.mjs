import test from 'node:test';
import {
  runAnalyticsSqlDeepDive,
} from '../shared-scenarios/28-analytics-sql-deep-dive.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('28 reference: analytics SQL deep dive on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runAnalyticsSqlDeepDive(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
