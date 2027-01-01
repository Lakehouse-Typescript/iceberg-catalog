#!/usr/bin/env node
import { createRequire } from 'node:module';
import { isRecord } from './shared/value-utils.js';

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === '--version') {
    const manifest: unknown = createRequire(import.meta.url)('../package.json');
    if (!isRecord(manifest) || typeof manifest.version !== 'string') {
      throw new Error('Invalid package version');
    }
    console.log(manifest.version);
    return;
  }
  const command = args[0] === 'serve' || args[0] === 'worker'
    ? args.shift()
    : undefined;
  if (args.length === 1 && (args[0] === '--help' || args[0] === '-h')) {
    if (command === 'worker') {
      process.stdout.write(
        'Usage: iceberg-catalog worker\n\n' +
          'Run the catalog maintenance worker.\n',
      );
      return;
    }
    process.stdout.write(
      'Usage: iceberg-catalog [serve [--port <port>] | worker]\n' +
        'The serve port defaults to ICEBERG_PORT or 8181.\n\n' +
        'Options:\n  -h, --help  Show this help\n' +
        '  --version   Print the installed version\n\n' +
        'Example:\n  iceberg-catalog serve --port 8182\n',
    );
    return;
  }
  if (command === 'worker') {
    if (args.length) {
      throw new Error('Usage: iceberg-catalog [serve | worker]');
    }
    const { runMaintenanceWorker } = await import('./cli-commands.js');
    await runMaintenanceWorker();
    return;
  }
  let port: string | undefined;
  if (args.length === 2 && args[0] === '--port') {
    port = args[1];
  } else if (args.length === 1 && args[0]?.startsWith('--port=')) {
    port = args[0].slice('--port='.length);
  } else if (args.length !== 0) {
    throw new Error(
      args[0]?.startsWith('-')
        ? `Unknown option ${args[0]}. Run iceberg-catalog --help for usage.`
        : 'Usage: iceberg-catalog [serve | worker]',
    );
  }
  if (port !== undefined && (!/^\d+$/u.test(port) || Number(port) > 65535)) {
    throw new Error('--port must be an integer from 0 to 65535');
  }
  const { serveCatalog } = await import('./cli-commands.js');
  await serveCatalog(port === undefined
    ? process.env
    : { ...process.env, ICEBERG_PORT: port });
}

try {
  await main();
} catch (error) {
  const message = error instanceof Error ? error.message : 'Unknown error';
  process.stderr.write(`${message}\n`);
  process.exitCode = 1;
}
