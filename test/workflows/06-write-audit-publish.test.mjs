import test from 'node:test';
import {
  runWriteAuditPublish,
} from '../shared-scenarios/06-write-audit-publish.mjs';
import { startLakehouse } from './lakehouse.mjs';

test('06 write-audit-publish nightly settlements with branches, quarantine, and fast-forward',
  async (t) => runWriteAuditPublish(t, { startLakehouse }));
