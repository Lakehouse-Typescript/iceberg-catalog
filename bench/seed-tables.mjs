import { readFile } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { resolve } from 'node:path';

const help = `Usage: node bench/seed-tables.mjs <profile.json> [options]

Options:
  --namespace <name>    Namespace to seed (default bench-tables-100000).
  --count <number>      Number of tables per service (default 100000).
  --prefix <name>       Table name prefix (default bench_table_).
  --concurrency <n>     Parallel requests per service (default 32).
  --help                Show this message.

Tables are created through each service's REST API. Credentials come from the
environment variables named in the profile.`;

function parseArguments(args) {
  const options = {
    namespace: 'bench-tables-100000',
    count: 100_000,
    prefix: 'bench_table_',
    concurrency: 32,
  };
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
    if (argument === '--namespace') {
      options.namespace = value;
    } else if (argument === '--count') {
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
  if (!/^[A-Za-z0-9_-]+$/u.test(options.namespace)) {
    throw new Error('--namespace must be a one-level namespace identifier');
  }
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(options.prefix)) {
    throw new Error('--prefix must start with a letter or underscore and '
      + 'contain only letters, numbers, and underscores');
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

function expandString(value, variables) {
  return value.replace(/\{\{([^{}]+)\}\}/gu, (_match, name) => {
    const resolved = variables[name];
    if (resolved === undefined || resolved === null) {
      throw new Error(`Template value ${name} is not available`);
    }
    return encodeURIComponent(String(resolved));
  });
}

async function requestHeaders(service) {
  const variables = {
    ...service.variables,
  };
  const headers = Object.fromEntries(
    Object.entries(service.headers ?? {}).map(([name, value]) => [
      name,
      expandString(String(value), variables),
    ]),
  );
  const auth = service.auth;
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
      signal: AbortSignal.timeout(30_000),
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

function routeUrl(service, routeName, variables) {
  const route = service.routes?.[routeName];
  if (typeof route !== 'string') {
    throw new Error(`Service has no ${routeName} route`);
  }
  return new URL(expandString(route, variables), service.baseUrl);
}

async function seedService(name, service, options) {
  const variables = {
    ...service.variables,
    namespace: options.namespace,
  };
  const headers = {
    ...(await requestHeaders(service)),
    'content-type': 'application/json',
  };
  const namespaceResponse = await fetch(
    routeUrl(service, 'namespaceCreate', variables),
    {
      method: 'POST',
      headers,
      body: JSON.stringify({
        namespace: [options.namespace],
        properties: { owner: 'benchmark' },
      }),
      signal: AbortSignal.timeout(30_000),
    },
  );
  const namespaceCreated = namespaceResponse.status === 200 ||
    namespaceResponse.status === 201;
  const namespaceExists = namespaceCreated || namespaceResponse.status === 409;
  await namespaceResponse.body?.cancel();
  if (!namespaceExists) {
    throw new Error(`${name} could not prepare the fixture namespace `
      + `(HTTP ${namespaceResponse.status})`);
  }

  const tableUrl = routeUrl(service, 'tableCreate', variables);
  const fields = [
    { id: 1, name: 'id', required: false, type: 'long' },
    { id: 2, name: 'category', required: false, type: 'string' },
    { id: 3, name: 'event_time', required: false, type: 'timestamptz' },
  ];
  const nameWidth = String(options.count - 1).length;
  const progressInterval = Math.max(1_000, Math.floor(options.count / 10));
  let nextIndex = 0;
  let created = 0;
  let alreadyPresent = 0;
  let failed = 0;
  const failures = [];
  const started = performance.now();
  await Promise.all(Array.from({ length: options.concurrency }, async () => {
    while (true) {
      const index = nextIndex;
      nextIndex += 1;
      if (index >= options.count) {
        return;
      }
      const tableName = options.prefix + String(index).padStart(nameWidth, '0');
      let response;
      let lastError;
      for (let attempt = 0; attempt < 4; attempt += 1) {
        try {
          response = await fetch(tableUrl, {
            method: 'POST',
            headers,
            body: JSON.stringify({
              name: tableName,
              schema: { type: 'struct', 'schema-id': 0, fields },
            }),
            signal: AbortSignal.timeout(30_000),
          });
          if (
            (response.status < 500 && response.status !== 429) || attempt === 3
          ) {
            break;
          }
          await response.body?.cancel();
          response = undefined;
        } catch (error) {
          lastError = error;
        }
        if (attempt < 3) {
          await new Promise((resolveDelay) =>
            setTimeout(resolveDelay, 25 * (attempt + 1)));
        }
      }
      if (!response) {
        failed += 1;
        if (failures.length < 5) {
          failures.push(`${tableName}: ${lastError instanceof Error
            ? lastError.message
            : 'request failed'}`);
        }
      } else if (
        response.status === 200 || response.status === 201 ||
        response.status === 204
      ) {
        created += 1;
      } else if (response.status === 409) {
        alreadyPresent += 1;
      } else {
        failed += 1;
        if (failures.length < 5) {
          failures.push(`${tableName}: HTTP ${response.status}`);
        }
      }
      if (response) {
        await response.arrayBuffer();
      }
      if ((index + 1) % progressInterval === 0) {
        process.stdout.write(
          `${name} seeded ${index + 1}/${options.count} tables\n`,
        );
      }
    }
  }));
  const elapsedMs = performance.now() - started;
  const completed = created + alreadyPresent;
  const result = {
    service: name,
    namespace: options.namespace,
    count: options.count,
    prefix: options.prefix,
    namespaceCreated,
    created,
    alreadyPresent,
    failed,
    elapsedMs: Number(elapsedMs.toFixed(1)),
    tablesPerSecond: Number((completed / (elapsedMs / 1000)).toFixed(2)),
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
  process.stderr.write((error instanceof Error ? error.message : String(error))
    + '\n');
  process.exitCode = 1;
});
