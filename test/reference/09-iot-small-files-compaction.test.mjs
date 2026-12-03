import test from 'node:test';
import {
  runIotSmallFiles,
} from '../shared-scenarios/09-iot-small-files-compaction.mjs';
import {
  referenceSkip,
  startReferenceLakehouse,
} from './reference-lakehouse.mjs';

test('09 reference: IoT small files on Spark and Polaris', {
  skip: referenceSkip,
}, async (t) => runIotSmallFiles(t, {
  startLakehouse: startReferenceLakehouse,
  reference: true,
}));
