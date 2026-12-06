import { performance } from 'node:perf_hooks';
import { applyServiceAuthorization } from './service-auth.mjs';
import { parseProfileArguments } from './profile-arguments.mjs';
import {
  parseSeedOption,
  reportSeedError,
  reportSeedResult,
  runSeedCli,
} from './seed-utils.mjs';

const help = `Usage: node bench/seed-namespaces.mjs <profile.json> [options]

Options:
  --count <number>       Number of namespaces to create per service (default 100000).
  --prefix <name>        Namespace name prefix (default bench-large-).
  --concurrency <number> Parallel requests per service (default 32).
  --help                 Show this message.

Credentials come from the environment variables named in the profile.`;

function parseArguments(args) {
  const options = parseProfileArguments(
    args,
    { count: 100_000, prefix: 'bench-large-', concurrency: 32 },
    parseSeedOption,
  );
  if (
    !options.prefix || /[./]/u.test(options.prefix) ||
    options.prefix.includes('\u001f')
  ) {
    throw new Error('--prefix must be a non-empty single-level namespace prefix');
  }
  return options;
}

async function requestHeaders(service) {
  const headers = { ...service.headers };
  return applyServiceAuthorization(service, headers);
}

async function seedService(name, service, options) {
  const route = service.routes?.namespaceCreate;
  if (typeof route !== 'string') {
    throw new Error(`${name} has no namespaceCreate route`);
  }
  const url = new URL(route, service.baseUrl);
  const headers = {
    ...(await requestHeaders(service)),
    'content-type': 'application/json',
  };
  let next = 0;
  let created = 0;
  let existed = 0;
  let failed = 0;
  const failures = [];
  const started = performance.now();
  await Promise.all(Array.from({ length: options.concurrency }, async () => {
    while (true) {
      const index = next;
      next += 1;
      if (index >= options.count) {
        return;
      }
      const namespace = `${options.prefix}${String(index).padStart(6, '0')}`;
      let response;
      let lastError;
      for (let attempt = 0; attempt < 4; attempt += 1) {
        try {
          response = await fetch(url, {
            method: 'POST',
            headers,
            body: JSON.stringify({
              namespace: [namespace],
              properties: { owner: 'benchmark' },
            }),
            signal: AbortSignal.timeout(30_000),
          });
          break;
        } catch (error) {
          lastError = error;
          if (attempt < 3) {
            await new Promise((resolveDelay) =>
              setTimeout(resolveDelay, 25 * (attempt + 1)));
          }
        }
      }
      if (!response) {
        failed += 1;
        if (failures.length < 5) {
          failures.push(`${namespace}: ${lastError instanceof Error
            ? lastError.message
            : 'request failed'}`);
        }
      } else if (response.status === 200 || response.status === 201) {
        created += 1;
      } else if (response.status === 409) {
        existed += 1;
      } else {
        failed += 1;
        if (failures.length < 5) {
          failures.push(`${namespace}: HTTP ${response.status}`);
        }
        await response.body?.cancel();
      }
      if ((index + 1) % 10_000 === 0) {
        process.stdout.write(`${name} seeded ${index + 1}/${options.count}\n`);
      }
    }
  }));
  const elapsedMs = performance.now() - started;
  const result = {
    service: name,
    count: options.count,
    prefix: options.prefix,
    created,
    alreadyPresent: existed,
    failed,
    elapsedMs: Number(elapsedMs.toFixed(1)),
    namespacesPerSecond: Number(((created + existed) / (elapsedMs / 1000))
      .toFixed(2)),
    failures,
  };
  return reportSeedResult(result);
}

runSeedCli(process.argv.slice(2), help, parseArguments, seedService)
  .catch(reportSeedError);
