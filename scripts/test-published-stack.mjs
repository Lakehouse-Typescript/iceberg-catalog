import { execFileSync } from 'node:child_process';
import {
  mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const consumer = mkdtempSync(join(tmpdir(), 'iceberg-published-consumer-'));
const artifacts = join(consumer, 'artifacts');
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';

try {
  mkdirSync(artifacts, { recursive: true });
  const report = execFileSync(npm, [
    'pack', '--json', '--pack-destination', artifacts,
  ], {
    cwd: root, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
  });
  const [{ filename }] = JSON.parse(report);
  const archive = join(artifacts, filename);
  writeFileSync(join(consumer, 'package.json'), '{"private":true}\n');
  execFileSync(npm, [
    'install', '--strict-peer-deps', '--omit=optional', '--no-audit',
    '--no-fund', archive,
  ], { cwd: consumer, stdio: 'inherit' });
  execFileSync(npm, ['ls', '--all', '--json'], {
    cwd: consumer, stdio: ['ignore', 'pipe', 'inherit'],
  });

  const smoke = readFileSync(join(root, 'test/package/packed-stack.mjs'));
  execFileSync(process.execPath, ['--input-type=module'], {
    cwd: consumer, input: smoke, stdio: ['pipe', 'inherit', 'inherit'],
  });
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
