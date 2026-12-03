import test from 'node:test';
import {
  runClickstreamSchemaEvolution,
} from '../shared-scenarios/04-clickstream-schema-evolution.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('04 reference: clickstream schema evolution on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runClickstreamSchemaEvolution(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
