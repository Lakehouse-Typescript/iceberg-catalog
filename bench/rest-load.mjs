import { randomUUID } from 'node:crypto';
import http from 'node:http';
import https from 'node:https';
import os from 'node:os';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';

const help = `Usage: node bench/rest-load.mjs <profile.json> [options]

Options:
  --out <path>          Write JSON results to this path.
  --workload <id>       Run only this workload. May be repeated.
  --warmup-ms <number>  Override the profile warmup duration.
  --duration-ms <number> Override the measured duration per round.
  --rounds <number>     Override the measured rounds.
  --concurrency <list>  Override concurrency, for example 1,8,32.
  --help                Show this message.

Profiles contain service endpoints, credentials by environment variable,
workload requests, and the measurement schedule. Secrets are never written
to the result file.`;

function parseArguments(args) {
  const options = { workloadIds: [] };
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
    if (argument === '--out') {
      options.output = value;
    } else if (argument === '--workload') {
      options.workloadIds.push(value);
    } else if (argument === '--warmup-ms') {
      options.warmupMs = positiveNumber(value, argument, true);
    } else if (argument === '--duration-ms') {
      options.durationMs = positiveNumber(value, argument);
    } else if (argument === '--rounds') {
      options.rounds = positiveNumber(value, argument);
    } else if (argument === '--concurrency') {
      options.concurrency = value.split(',').map((item) =>
        positiveNumber(item, argument));
    } else {
      throw new Error(`Unknown option: ${argument}`);
    }
    index += 1;
  }
  return options;
}

function positiveNumber(value, label, allowZero = false) {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < (allowZero ? 0 : 1)) {
    throw new Error(`${label} must be a ${allowZero ? 'non-negative' : 'positive'} integer`);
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
  return value
    .replace(/\$\{env:([A-Za-z_][A-Za-z0-9_]*)\}/gu, (_match, name) =>
      environmentValue(name))
    .replace(/\{\{([^{}]+)\}\}/gu, (_match, name) => {
      const resolved = variables[name];
      if (resolved === undefined || resolved === null) {
        throw new Error(`Template value ${name} is not available`);
      }
      return String(resolved);
    });
}

function expandValue(value, variables) {
  if (typeof value === 'string') {
    return expandString(value, variables);
  }
  if (Array.isArray(value)) {
    return value.map((item) => expandValue(item, variables));
  }
  if (value && typeof value === 'object') {
    if (Object.keys(value).length === 1 && '$repeat' in value) {
      const { count, template, startAt = 1 } = value.$repeat;
      if (!Number.isSafeInteger(count) || count < 0 || count > 100_000) {
        throw new Error('$repeat count must be between 0 and 100000');
      }
      return Array.from({ length: count }, (_, index) => expandValue(
        template,
        {
          ...variables,
          index,
          fieldId: index + startAt,
          fieldName: `field_${index}`,
        },
      ));
    }
    return Object.fromEntries(Object.entries(value).map(([key, item]) =>
      [key, expandValue(item, variables)]));
  }
  return value;
}

function requestHeaders(service, request, variables) {
  const headers = {
    connection: 'keep-alive',
    ...service.headers,
    ...request.headers,
  };
  return Object.fromEntries(Object.entries(expandValue(headers, variables))
    .map(([key, value]) => [key.toLowerCase(), String(value)]));
}

function requestUrl(service, request, variables) {
  const path = request.path ?? service.routes?.[request.route];
  if (typeof path !== 'string') {
    throw new Error(`Request path is missing for route ${request.route ?? ''}`);
  }
  const url = new URL(expandString(path, variables), service.baseUrl);
  for (const [key, value] of Object.entries(
    expandValue(request.query ?? {}, variables),
  )) {
    if (value !== undefined && value !== null) {
      url.searchParams.set(key, String(value));
    }
  }
  return url;
}

function makeRequest(service, agents, request, variables, timeoutMs) {
  const started = performance.now();
  let url;
  let body;
  let headers;
  try {
    url = requestUrl(service, request, variables);
    headers = requestHeaders(service, request, variables);
    if (request.body !== undefined) {
      const expandedBody = expandValue(request.body, variables);
      body = typeof expandedBody === 'string'
        ? expandedBody
        : JSON.stringify(expandedBody);
      if (!headers['content-type']) {
        headers['content-type'] = 'application/json';
      }
      headers['content-length'] = String(Buffer.byteLength(body));
    }
  } catch (error) {
    return Promise.reject(error);
  }
  const transport = url.protocol === 'https:' ? https : http;
  const agent = url.protocol === 'https:' ? agents.https : agents.http;
  return new Promise((resolveRequest, rejectRequest) => {
    const outgoing = transport.request(url, {
      method: request.method ?? 'GET',
      headers,
      agent,
    }, (response) => {
      const chunks = [];
      let bytes = 0;
      response.on('data', (chunk) => {
        chunks.push(chunk);
        bytes += chunk.length;
      });
      response.on('end', () => {
        resolveRequest({
          status: response.statusCode ?? 0,
          headers: response.headers,
          body: Buffer.concat(chunks).toString('utf8'),
          bytes,
          latencyMs: performance.now() - started,
        });
      });
      response.on('error', rejectRequest);
    });
    outgoing.setTimeout(timeoutMs, () => {
      outgoing.destroy(new Error(`Request timed out after ${timeoutMs} ms`));
    });
    outgoing.on('error', rejectRequest);
    outgoing.end(body);
  });
}

async function serviceHeaders(service) {
  const headers = expandValue(service.headers ?? {}, {});
  const auth = service.auth;
  if (!auth || auth.type === 'none') {
    return headers;
  }
  if (auth.type === 'bearerEnv') {
    headers.authorization = `Bearer ${environmentValue(auth.tokenEnv)}`;
    return headers;
  }
  if (auth.type === 'basicEnv') {
    const secret = environmentValue(auth.passwordEnv);
    headers.authorization = 'Basic ' + Buffer.from(
      `${auth.username}:${secret}`,
    ).toString('base64');
    return headers;
  }
  if (auth.type === 'oauthClientCredentials') {
    const secret = environmentValue(auth.clientSecretEnv);
    const tokenUrl = new URL(auth.tokenPath, service.baseUrl);
    const form = new URLSearchParams({
      grant_type: 'client_credentials',
      scope: auth.scope,
    });
    const response = await fetch(tokenUrl, {
      method: 'POST',
      headers: {
        authorization: 'Basic ' + Buffer.from(
          `${auth.clientId}:${secret}`,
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

function withHeaders(request, service) {
  return {
    ...request,
    headers: { ...service.headers, ...request.headers },
  };
}

function findResponseValue(response, path) {
  if (path.startsWith('$header:')) {
    return response.headers[path.slice(8).toLowerCase()];
  }
  if (!path.startsWith('$body:')) {
    throw new Error(`Capture path must start with $body: or $header: (${path})`);
  }
  const body = JSON.parse(response.body);
  const segments = path.slice(6)
    .replace(/^\$\.?/u, '')
    .replace(/^\./u, '')
    .split('.')
    .filter(Boolean);
  let value = body;
  for (const segment of segments) {
    value = value?.[segment];
  }
  return value;
}

function acceptedStatus(status, step, workload) {
  const accepted = step.successStatuses ?? workload.successStatuses;
  return accepted
    ? accepted.includes(status)
    : status >= 200 && status < 300;
}

function recordResponse(
  response,
  step,
  workload,
  samples,
  conflictTracker,
) {
  const key = String(response.status);
  samples.statusCounts[key] = (samples.statusCounts[key] ?? 0) + 1;
  samples.requestCount += 1;
  samples.bytesReceived += response.bytes;
  samples.requestLatencies.push(response.latencyMs);
  if (workload.conflictStatuses?.includes(response.status)) {
    samples.conflictResponses += 1;
    if (conflictTracker) {
      conflictTracker.responses += 1;
    }
  }
  const success = acceptedStatus(response.status, step, workload);
  if (success) {
    samples.successfulRequests += 1;
  } else {
    samples.failedRequests += 1;
  }
  return success;
}

async function executeStep(
  service,
  agents,
  step,
  workload,
  variables,
  timeoutMs,
  samples,
  conflictTracker,
) {
  const request = withHeaders(step, service);
  const requestVariables = { ...variables, ...step.variables };
  const pagination = step.pagination;
  const maximumPages = pagination?.maximumPages ?? 10_000;
  let query = request.query ?? {};
  let token = pagination ? query[pagination.tokenQueryParam] ?? '' : undefined;
  let success = true;
  let pageCount = 0;
  while (true) {
    const pageRequest = pagination
      ? { ...request, query: { ...query, [pagination.tokenQueryParam]: token } }
      : request;
    const requestStarted = performance.now();
    let response;
    try {
      response = await makeRequest(
        service,
        agents,
        pageRequest,
        requestVariables,
        timeoutMs,
      );
    } catch {
      samples.statusCounts.error = (samples.statusCounts.error ?? 0) + 1;
      samples.requestCount += 1;
      samples.failedRequests += 1;
      samples.requestLatencies.push(performance.now() - requestStarted);
      return false;
    }
    if (!recordResponse(
      response, step, workload, samples, conflictTracker,
    )) {
      success = false;
    }
    if (step.capture) {
      for (const [name, path] of Object.entries(step.capture)) {
        variables[name] = findResponseValue(response, path);
        requestVariables[name] = variables[name];
      }
    }
    if (!pagination) {
      break;
    }
    let data;
    try {
      data = JSON.parse(response.body);
    } catch {
      return false;
    }
    token = data[pagination.tokenResponseField];
    pageCount += 1;
    if (pageCount === pagination.captureTokenAtPage && token) {
      variables[pagination.captureTokenAs ?? 'pageToken'] = token;
    }
    if (token === null || token === undefined || token === '') {
      break;
    }
    if (pageCount >= maximumPages) {
      samples.paginationSteps += 1;
      samples.paginationPages += pageCount;
      samples.failedRequests += 1;
      samples.statusCounts.pagination_limit =
        (samples.statusCounts.pagination_limit ?? 0) + 1;
      return false;
    }
    if (pageCount === pagination.stopAfterPage) {
      break;
    }
    query = { ...query, [pagination.tokenQueryParam]: token };
  }
  if (pagination) {
    samples.paginationSteps += 1;
    samples.paginationPages += pageCount;
  }
  return success;
}

async function runIteration(
  serviceName,
  service,
  agents,
  workload,
  clientId,
  iteration,
  runId,
  timeoutMs,
  samples,
  collect,
  deferredCleanups,
  clientVariables,
) {
  const plan = choosePlan(workload, serviceName);
  const variables = {
    ...service.variables,
    ...service.activeVariables,
    ...workload.variables,
    ...plan.variables,
    ...clientVariables,
    runId,
    clientId,
    iteration,
    unique: workload.clientScopedUnique === true && clientVariables?.unique
      ? clientVariables.unique
      : `bench-${runId}-${clientId}-${iteration}`,
  };
  const setup = plan.setupByService?.[serviceName] ?? plan.setup ??
    workload.setupByService?.[serviceName] ?? [];
  const cleanup = plan.cleanupByService?.[serviceName] ?? plan.cleanup ??
    workload.cleanupByService?.[serviceName] ?? [];
  const steps = plan.stepsByService?.[serviceName] ?? plan.steps ??
    workload.stepsByService?.[serviceName] ?? [
      plan.requests?.[serviceName] ?? workload.requests?.[serviceName],
    ];
  if (!steps.every((step) => step && typeof step === 'object')) {
    throw new Error(`Workload ${workload.id} has no request for ${serviceName}`);
  }
  for (const step of asArray(setup)) {
    const setupSamples = emptySamples();
    const succeeded = await executeStep(
      service,
      agents,
      step,
      plan,
      variables,
      timeoutMs,
      setupSamples,
    );
    if (!succeeded) {
      if (collect) {
        samples.setupFailures += 1;
      }
      return false;
    }
  }
  const conflictTracker = { responses: 0 };
  const sequenceStarted = performance.now();
  let success = true;
  for (const step of steps) {
    if (!await executeStep(
      service,
      agents,
      step,
      plan,
      variables,
      timeoutMs,
      samples,
      conflictTracker,
    )) {
      success = false;
    }
  }
  const sequenceLatency = performance.now() - sequenceStarted;
  if (collect) {
    samples.sequenceCount += 1;
    samples.sequenceLatencies.push(sequenceLatency);
    if (conflictTracker.responses > 0) {
      samples.conflictSequences += 1;
    }
    if (success) {
      samples.successfulSequences += 1;
    } else {
      samples.failedSequences += 1;
    }
  }
  if (workload.cleanupAfterPhase === true && success) {
    for (const step of asArray(cleanup)) {
      deferredCleanups.push({ step, plan, variables });
    }
  } else {
    for (const step of asArray(cleanup)) {
      const cleanupSamples = emptySamples();
      const succeeded = await executeStep(
        service,
        agents,
        step,
        plan,
        variables,
        timeoutMs,
        cleanupSamples,
      );
      if (!succeeded && collect) {
        samples.cleanupFailures += 1;
      }
    }
  }
  return success;
}

function choosePlan(workload, serviceName) {
  const choices = workload.mixByService?.[serviceName];
  if (!choices) {
    return workload;
  }
  const totalWeight = choices.reduce((total, choice) =>
    total + choice.weight, 0);
  let selection = Math.random() * totalWeight;
  for (const choice of choices) {
    selection -= choice.weight;
    if (selection < 0) {
      return choice;
    }
  }
  return choices.at(-1) ?? workload;
}

function asArray(value) {
  if (value === undefined || value === null) {
    return [];
  }
  return Array.isArray(value) ? value : [value];
}

function emptySamples() {
  return {
    statusCounts: {},
    requestCount: 0,
    successfulRequests: 0,
    failedRequests: 0,
    conflictResponses: 0,
    bytesReceived: 0,
    paginationSteps: 0,
    paginationPages: 0,
    requestLatencies: [],
    sequenceCount: 0,
    successfulSequences: 0,
    failedSequences: 0,
    conflictSequences: 0,
    sequenceLatencies: [],
    setupFailures: 0,
    cleanupFailures: 0,
  };
}

async function runPhase(
  serviceName,
  service,
  agents,
  workload,
  concurrency,
  durationMs,
  timeoutMs,
  collect,
  runId,
  maximumIterations,
) {
  const samples = emptySamples();
  const deferredCleanups = [];
  const clientSetupIterations = positiveNumber(
    String(workload.clientSetupIterations ?? 1),
    'clientSetupIterations',
  );
  const clientFixtures = await Promise.all(Array.from(
    { length: concurrency },
    async (_, clientId) => {
      const fixtureVariables = {
        ...service.variables,
        ...service.activeVariables,
        ...workload.variables,
        runId,
        clientId,
        iteration: 0,
        unique: `bench-${runId}-${clientId}-fixture`,
      };
      const setup = workload.clientSetupByService?.[serviceName] ??
        workload.clientSetup ?? [];
      let setupSucceeded = true;
      for (
        let iteration = 0;
        iteration < clientSetupIterations && setupSucceeded;
        iteration += 1
      ) {
        const variables = {
          ...fixtureVariables,
          iteration,
          unique: workload.clientScopedUnique === true
            ? fixtureVariables.unique
            : `bench-${runId}-${clientId}-${iteration}`,
        };
        for (const step of asArray(setup)) {
          try {
            if (!await executeStep(
              service,
              agents,
              step,
              workload,
              variables,
              timeoutMs,
              emptySamples(),
            )) {
              setupSucceeded = false;
              break;
            }
          } catch {
            setupSucceeded = false;
            break;
          }
        }
        Object.assign(fixtureVariables, variables);
      }
      return { variables: fixtureVariables, setupSucceeded, clientId };
    },
  ));
  if (collect) {
    samples.setupFailures += clientFixtures.filter((fixture) =>
      !fixture.setupSucceeded).length;
  }
  const started = performance.now();
  const deadline = started + durationMs;
  await Promise.all(Array.from({ length: concurrency }, async (_, clientId) => {
    const fixture = clientFixtures[clientId];
    if (!fixture.setupSucceeded) {
      return;
    }
    let iteration = 0;
    while (
      performance.now() < deadline &&
      (maximumIterations === undefined || iteration < maximumIterations)
    ) {
      await runIteration(
        serviceName,
        service,
        agents,
        workload,
        clientId,
        iteration,
        runId,
        timeoutMs,
        samples,
        collect,
        deferredCleanups,
        fixture.variables,
      );
      iteration += 1;
    }
  }));
  const elapsedMs = performance.now() - started;
  let cleanupFailures = 0;
  const cleanupConcurrency = Math.max(concurrency, 8);
  for (
    let offset = 0;
    offset < deferredCleanups.length;
    offset += cleanupConcurrency
  ) {
    const batch = deferredCleanups.slice(offset, offset + cleanupConcurrency);
    const succeeded = await Promise.all(batch.map(async (cleanup) => {
      const cleanupSamples = emptySamples();
      return await executeStep(
        service,
        agents,
        cleanup.step,
        cleanup.plan,
        cleanup.variables,
        timeoutMs,
        cleanupSamples,
      );
    }));
    cleanupFailures += succeeded.filter((value) => !value).length;
  }
  if (collect) {
    samples.cleanupFailures += cleanupFailures;
  }
  const clientCleanup = workload.clientCleanupByService?.[serviceName] ??
    workload.clientCleanup ?? [];
  const clientCleanupIterations = positiveNumber(
    String(workload.clientCleanupIterations ?? clientSetupIterations),
    'clientCleanupIterations',
  );
  const clientCleanupResults = await Promise.all(clientFixtures.map(
    async (fixture) => {
      let succeeded = true;
      for (
        let iteration = 0;
        iteration < clientCleanupIterations;
        iteration += 1
      ) {
        const variables = {
          ...fixture.variables,
          iteration,
          unique: workload.clientScopedUnique === true
            ? fixture.variables.unique
            : `bench-${runId}-${fixture.clientId}-${iteration}`,
        };
        for (const step of asArray(clientCleanup)) {
          try {
            if (!await executeStep(
              service,
              agents,
              step,
              workload,
              variables,
              timeoutMs,
              emptySamples(),
            )) {
              succeeded = false;
            }
          } catch {
            succeeded = false;
          }
        }
      }
      return succeeded;
    },
  ));
  if (collect) {
    samples.cleanupFailures += clientCleanupResults.filter((succeeded) =>
      !succeeded).length;
  }
  return { samples, elapsedMs };
}

function percentile(sortedValues, fraction) {
  if (sortedValues.length === 0) {
    return null;
  }
  return sortedValues[Math.min(
    sortedValues.length - 1,
    Math.ceil(sortedValues.length * fraction) - 1,
  )];
}

function summarizeLatencies(values) {
  const sorted = [...values].sort((left, right) => left - right);
  const at = (fraction) => {
    const value = percentile(sorted, fraction);
    return value === null ? null : Number(value.toFixed(3));
  };
  return {
    p50Ms: at(0.5),
    p95Ms: at(0.95),
    p99Ms: at(0.99),
  };
}

function summarizeResult(result, concurrency, samples, elapsedMs, includeRaw) {
  const elapsedSeconds = elapsedMs / 1000;
  const summary = {
    ...result,
    concurrency,
    elapsedMs: Number(elapsedMs.toFixed(1)),
    requestCount: samples.requestCount,
    successfulRequests: samples.successfulRequests,
    failedRequests: samples.failedRequests,
    conflictResponses: samples.conflictResponses,
    requestsPerSecond: Number((samples.requestCount / elapsedSeconds)
      .toFixed(2)),
    successfulRequestsPerSecond: Number((samples.successfulRequests /
      elapsedSeconds).toFixed(2)),
    statusCounts: samples.statusCounts,
    bytesReceived: samples.bytesReceived,
    paginationSteps: samples.paginationSteps,
    paginationPages: samples.paginationPages,
    sequenceCount: samples.sequenceCount,
    successfulSequences: samples.successfulSequences,
    failedSequences: samples.failedSequences,
    conflictSequences: samples.conflictSequences,
    sequencesPerSecond: Number((samples.sequenceCount / elapsedSeconds)
      .toFixed(2)),
    setupFailures: samples.setupFailures,
    cleanupFailures: samples.cleanupFailures,
    requestLatency: summarizeLatencies(samples.requestLatencies),
    sequenceLatency: summarizeLatencies(samples.sequenceLatencies),
  };
  if (includeRaw) {
    summary.rawRequestLatenciesMs = samples.requestLatencies;
    summary.rawSequenceLatenciesMs = samples.sequenceLatencies;
  }
  return summary;
}

function createAgents(maxSockets) {
  return {
    http: new http.Agent({ keepAlive: true, maxSockets }),
    https: new https.Agent({ keepAlive: true, maxSockets }),
  };
}

function shuffled(values) {
  const result = [...values];
  for (let index = result.length - 1; index > 0; index -= 1) {
    const swapIndex = Math.floor(Math.random() * (index + 1));
    [result[index], result[swapIndex]] = [result[swapIndex], result[index]];
  }
  return result;
}

function measurementSettings(profile, overrides, workload = {}) {
  const settings = {
    ...profile.measurement,
    ...workload.measurement,
  };
  return {
    warmupMs: overrides.warmupMs ?? settings.warmupMs ?? 15_000,
    durationMs: overrides.durationMs ?? settings.durationMs ?? 60_000,
    rounds: overrides.rounds ?? settings.rounds ?? 3,
    concurrency: overrides.concurrency ?? settings.concurrency ?? [1, 8, 32],
    requestTimeoutMs: settings.requestTimeoutMs ?? 30_000,
  };
}

async function prepareServices(services) {
  const prepared = {};
  for (const [name, service] of Object.entries(services)) {
    prepared[name] = {
      ...service,
      headers: await serviceHeaders(service),
      variables: expandValue(service.variables ?? {}, {}),
    };
  }
  return prepared;
}

async function main() {
  const options = parseArguments(process.argv.slice(2));
  if (options.help) {
    process.stdout.write(help + '\n');
    return;
  }
  const profilePath = options.profile;
  if (!profilePath) {
    throw new Error('A profile JSON path is required');
  }
  const profile = JSON.parse(await readFile(resolve(profilePath), 'utf8'));
  if (!profile.services) {
    throw new Error('Profile must define services');
  }
  let allWorkloads = profile.workloads;
  if (profile.workloadsModule) {
    const modulePath = resolve(
      dirname(resolve(profilePath)),
      profile.workloadsModule,
    );
    const suiteModule = await import(pathToFileURL(modulePath).href);
    allWorkloads = await suiteModule.createWorkloads?.(profile);
  }
  if (!Array.isArray(allWorkloads) || allWorkloads.length === 0) {
    throw new Error('Profile must define a non-empty workload list');
  }
  const workloads = options.workloadIds.length
    ? allWorkloads.filter((item) => options.workloadIds.includes(item.id))
    : allWorkloads;
  if (workloads.length === 0) {
    throw new Error('No workloads matched the requested IDs');
  }
  const settings = measurementSettings(profile, options);
  const services = await prepareServices(profile.services);
  const maximumConcurrency = Math.max(
    ...settings.concurrency,
    ...workloads.flatMap((workload) =>
      measurementSettings(profile, options, workload).concurrency),
  );
  const agents = Object.fromEntries(Object.entries(services).map(([name]) =>
    [name, createAgents(maximumConcurrency)]));
  const startedAt = new Date().toISOString();
  const results = [];
  const includeRaw = profile.includeRawSamples === true;
  const runId = randomUUID();
  for (const workload of workloads) {
    const settings = measurementSettings(profile, options, workload);
    for (const serviceName of Object.keys(services)) {
      const service = services[serviceName];
      service.activeVariables = {
        ...service.variables,
        ...workload.variables,
        runId,
        clientId: 0,
        iteration: 0,
        unique: `bench-prep-${runId}-${workload.id}-${serviceName}`,
      };
      const preparation = workload.prepareByService?.[serviceName] ??
        workload.prepare ?? [];
      for (const step of asArray(preparation)) {
        const prepared = await executeStep(
          service,
          agents[serviceName],
          step,
          workload,
          service.activeVariables,
          settings.requestTimeoutMs,
          emptySamples(),
        );
        if (!prepared) {
          throw new Error(
            `Preparation failed for ${workload.id} on ${serviceName}`,
          );
        }
      }
    }
    for (const concurrency of settings.concurrency) {
      for (let round = 0; round < settings.rounds; round += 1) {
        for (const serviceName of shuffled(Object.keys(services))) {
          const service = services[serviceName];
          const serviceAgents = agents[serviceName];
          await runPhase(
            serviceName,
            service,
            serviceAgents,
            workload,
            concurrency,
            settings.warmupMs,
            settings.requestTimeoutMs,
            false,
            `${runId}-${workload.id}-${concurrency}-${round}-${serviceName}-warmup`,
            workload.maximumIterations,
          );
          const phase = await runPhase(
            serviceName,
            service,
            serviceAgents,
            workload,
            concurrency,
            settings.durationMs,
            settings.requestTimeoutMs,
            true,
            `${runId}-${workload.id}-${concurrency}-${round}-${serviceName}-measure`,
            workload.maximumIterations,
          );
          const result = summarizeResult({
            workload: workload.id,
            round: round + 1,
            service: serviceName,
            warmupMs: settings.warmupMs,
            durationMs: settings.durationMs,
          }, concurrency, phase.samples, phase.elapsedMs, includeRaw);
          results.push(result);
          process.stdout.write(
            `${workload.id} ${serviceName} c=${concurrency} ` +
              `round=${round + 1} requests=${result.requestCount} ` +
              `p95=${result.requestLatency.p95Ms ?? 'n/a'}ms\n`,
          );
        }
      }
    }
  }
  for (const agentSet of Object.values(agents)) {
    agentSet.http.destroy();
    agentSet.https.destroy();
  }
  const result = {
    profile: profile.name ?? null,
    metadata: profile.metadata ?? {},
    startedAt,
    completedAt: new Date().toISOString(),
    runtime: {
      node: process.version,
      platform: `${process.platform}-${process.arch}`,
      cpu: os.cpus()[0]?.model ?? null,
      logicalCpus: os.cpus().length,
      totalMemoryBytes: os.totalmem(),
    },
    measurement: settings,
    results,
  };
  const output = options.output ?? profile.output;
  if (output) {
    const outputPath = resolve(output);
    await mkdir(dirname(outputPath), { recursive: true });
    await writeFile(outputPath, JSON.stringify(result, null, 2));
    process.stdout.write(`${outputPath}\n`);
  } else {
    process.stdout.write(JSON.stringify(result) + '\n');
  }
}

main().catch((error) => {
  process.stderr.write((error instanceof Error ? error.message : String(error)) + '\n');
  process.exitCode = 1;
});
