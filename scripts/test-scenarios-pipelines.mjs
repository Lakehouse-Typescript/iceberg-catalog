import { readdir, rm } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const suite = resolve(root, 'test/scenarios-pipelines');
const privateDist = resolve(root, 'node_modules/.cache/pipelines-dist');
const catalogDist = process.env.ICEBERG_CATALOG_DIST ?? privateDist;

if (process.env.ICEBERG_CATALOG_DIST === undefined) {
  await rm(privateDist, { recursive: true, force: true });
  const compiler = resolve(root, 'node_modules/typescript/bin/tsc');
  const build = spawnSync(process.execPath, [
    compiler,
    '-p',
    'tsconfig.json',
    '--outDir',
    privateDist,
    '--noEmitOnError',
    'false',
    '--declaration',
    'false',
  ], { cwd: root, stdio: 'inherit' });
  if (build.error) {
    throw build.error;
  }
  if (build.status !== 0) {
    process.exit(build.status ?? 1);
  }
}

const files = (await readdir(suite))
  .filter((name) => /^\d.*\.test\.mjs$/u.test(name))
  .sort()
  .map((name) => resolve(suite, name));
if (files.length === 0) {
  throw new Error(`No pipeline scenario tests found in ${suite}`);
}

const result = spawnSync(process.execPath, [
  '--test',
  '--test-concurrency=2',
  ...files,
], {
  cwd: root,
  env: { ...process.env, ICEBERG_CATALOG_DIST: catalogDist },
  stdio: 'inherit',
});
if (result.error) {
  throw result.error;
}
process.exitCode = result.status ?? 1;
