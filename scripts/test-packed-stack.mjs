import { execFileSync } from 'node:child_process';
import {
  mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const consumer = mkdtempSync(join(tmpdir(), 'iceberg-pack-consumer-'));
const args = process.argv.slice(2);
const registry = args.includes('--registry');
const output = args.find(arg => arg !== '--registry');
const artifacts = output ? resolve(output) : join(consumer, 'artifacts');
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';

function pack(directory) {
  const report = execFileSync(npm, [
    'pack', '--json', '--pack-destination', artifacts,
  ], {
    cwd: directory, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
  });
  const [{ filename }] = JSON.parse(report);
  console.log(`Packed ${filename}`);
  return join(artifacts, filename);
}

try {
  mkdirSync(artifacts, { recursive: true });
  // A local candidate can hide missing declarations in the published provider.
  const archives = registry ? [pack(root)] : [
    pack(resolve(root, '../iceberg-typescript')),
    pack(resolve(root, '../iceberg-sql')),
    pack(root),
  ];
  writeFileSync(join(consumer, 'package.json'), '{"private":true}\n');
  execFileSync(npm, [
    'install', '--strict-peer-deps', '--omit=optional', '--no-audit',
    '--no-fund', ...archives,
  ], { cwd: consumer, stdio: 'inherit' });
  execFileSync(npm, ['ls', '--all', '--json'], {
    cwd: consumer, stdio: ['ignore', 'pipe', 'inherit'],
  });
  if (registry) {
    execFileSync(npm, ['ls', 'iceberg-typescript', 'iceberg-sql'], {
      cwd: consumer, stdio: 'inherit',
    });
  }
  // Exercise only the consumer's dependency graph, including declarations.
  const source = readFileSync(join(root, 'test/package/consumer.mts'));
  writeFileSync(join(consumer, 'consumer.mts'), source);
  execFileSync(process.execPath, [
    join(root, 'node_modules/typescript/bin/tsc'),
    '--strict', '--exactOptionalPropertyTypes', '--noUncheckedIndexedAccess',
    '--skipLibCheck', 'false', '--noEmit', '--module', 'nodenext',
    '--target', 'es2024', '--types', 'node', '--typeRoots',
    join(root, 'node_modules/@types'), 'consumer.mts',
  ], { cwd: consumer, stdio: 'inherit' });
  const smoke = readFileSync(join(root, 'test/package/packed-stack.mjs'));
  execFileSync(process.execPath, ['--input-type=module'], {
    cwd: consumer, input: smoke, stdio: ['pipe', 'inherit', 'inherit'],
  });
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
