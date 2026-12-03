import test from 'node:test';
import {
  runIotSmallFiles,
} from '../shared-scenarios/09-iot-small-files-compaction.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('09 IoT small files: compaction, manifest rewrite, and statistics',
  async (t) => runIotSmallFiles(t, { startLakehouse }));
