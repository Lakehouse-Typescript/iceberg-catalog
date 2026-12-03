import test from 'node:test';
import {
  runClickstreamSchemaEvolution,
} from '../shared-scenarios/04-clickstream-schema-evolution.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('04 clickstream schema and partition evolution across tracker generations',
  async (t) => runClickstreamSchemaEvolution(t, { startLakehouse }));
