import { readFile } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { resolve } from 'node:path';

const help = `Usage: node bench/seed-namespaces.mjs <profile.json> [options]

Options:
  --count <number>       Number of namespaces to create per service (default 100000).
  --prefix <name>        Namespace name prefix (default bench-large-).
  --concurrency <number> Parallel requests per service (default 32).
  --help                 Show this message.

Credentials come from the environment variables named in the profile.`;

function parseArguments(args) {
  const options = { count: 100_000, prefix: 'bench-large-', concurrency: 32 };
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index];
    if (index === 0 && !argument.startsWith('--')) {
      options.profile = argument;
      continue;
    }
    if (argument === '--help') {
      options.help = true;
      continue;
    }
    const value = args[index + 1];
    if (!value || value.startsWith('--')) {
      throw new Error(`Expected a value after ${argument}`);
    }
    if (argument === '--count') {
      options.count = positiveInteger(value, argument, 1_000_000);
    } else if (argument === '--prefix') {
      options.prefix = value;
    } else if (argument === '--concurrency') {
      options.concurrency = positiveInteger(value, argument, 256);
    } else {
      throw new Error(`Unknown option: ${argument}`);
    }
    index += 1;
  }
  if (
    !options.prefix || /[./]/u.test(options.prefix) ||
    options.prefix.includes('\u001f')
  ) {
    throw new Error('--prefix must be a non-empty single-level namespace prefix');
  }
  return options;
}

function positiveInteger(value, label, maximum) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1 || number > maximum) {
    throw new Error(`${label} must be an integer from 1 to ${maximum}`);
  }
  return number;
}

function environmentValue(name) {
  const value = process.env[name];
  if (value === undefined || value.length === 0) {
    throw new Error(`Required environment variable ${name} is not set`);
  }
  return value;
}

async function requestHeaders(service) {
  const auth = service.auth;
  const headers = { ...service.headers };
  if (!auth || auth.type === 'none') {
    return headers;
  }
  if (auth.type === 'bearerEnv') {
    headers.authorization = `Bearer ${environmentValue(auth.tokenEnv)}`;
    return headers;
  }
  if (auth.type === 'basicEnv') {
    headers.authorization = 'Basic ' + Buffer.from(
      `${auth.username}:${environmentValue(auth.passwordEnv)}`,
    ).toString('base64');
    return headers;
  }
  if (auth.type === 'oauthClientCredentials') {
    const tokenUrl = new URL(auth.tokenPath, service.baseUrl);
    const form = new URLSearchParams({
      grant_type: 'client_credentials',
      scope: auth.scope,
    });
    const response = await fetch(tokenUrl, {
      method: 'POST',
      headers: {
        authorization: 'Basic ' + Buffer.from(
          `${auth.clientId}:${environmentValue(auth.clientSecretEnv)}`,
        ).toString('base64'),
        'content-type': 'application/x-www-form-urlencoded',
      },
      body: form,
    });
    if (!response.ok) {
      throw new Error(`OAuth token request failed with ${response.status}`);
    }
    const token = (await response.json()).access_token;
    if (typeof token !== 'string' || token.length === 0) {
      throw new Error('OAuth token response has no access_token');
    }
    headers.authorization = `Bearer ${token}`;
    return headers;
  }
  throw new Error(`Unsupported auth type: ${auth.type}`);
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
  process.stdout.write(JSON.stringify(result) + '\n');
  return failed === 0;
}

async function main() {
  const options = parseArguments(process.argv.slice(2));
  if (options.help) {
    process.stdout.write(help + '\n');
    return;
  }
  if (!options.profile) {
    throw new Error('A profile JSON path is required');
  }
  const profile = JSON.parse(await readFile(resolve(options.profile), 'utf8'));
  if (!profile.services || Object.keys(profile.services).length === 0) {
    throw new Error('Profile must define at least one service');
  }
  const results = await Promise.all(Object.entries(profile.services).map(
    async ([name, service]) => await seedService(name, service, options),
  ));
  if (results.some((succeeded) => !succeeded)) {
    process.exitCode = 1;
  }
}

main().catch((error) => {
  process.stderr.write((error instanceof Error ? error.message : String(error)) + '\n');
  process.exitCode = 1;
});
