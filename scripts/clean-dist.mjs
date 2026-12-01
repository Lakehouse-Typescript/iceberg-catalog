import { rm } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const scriptsDirectory = dirname(fileURLToPath(import.meta.url));
await rm(resolve(scriptsDirectory, '../dist'), {
  recursive: true,
  force: true,
});
