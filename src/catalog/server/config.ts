import type { IcebergServerOptions } from '../types.js';
import { normalizeHost } from './host.js';
import { createIdempotencyContext } from '../rest/idempotency.js';
import { hasSharedBearerAuthorization } from '../auth-policy.js';
import { isResourceGrantAuthorizationEnabled } from '../access-control.js';
import { validateAuthorizationManagementStores } from
  '../authorization-store-validation.js';

const serverOptionNames: readonly string[] = [
  'catalog',
  'delegatedRestCatalog',
  'sqlCatalog',
  'prefix',
  'authenticate',
  'authorize',
  'sql',
  'limits',
  'shutdownTimeoutMs',
  'snapshotValidationCache',
  'allowedHosts',
  'fileIO',
  'logger',
  'locking',
  'catalogLocationLock',
  'catalogLocationLockSet',
  'idempotency',
  'pageTokenEncryptionKey',
  'reportMetrics',
  'loadStorageCredentials',
  'signStorageRequest',
  'loadTableEnrichment',
  'authorizationManagement',
  'scanPlanning',
  'softDelete',
  'closeCatalog',
];

function assertAllowedOptions(
  value: unknown,
  label: string,
  allowed: readonly string[],
  renamed: Readonly<Record<string, string>> = {},
): void {
  assertOptionsObject(value, label);
  for (const name of Object.keys(value)) {
    if (allowed.includes(name)) {
      continue;
    }
    const replacement = renamed[name];
    throw new TypeError(
      replacement === undefined
        ? 'Unknown ' + label + ' option "' + name + '"'
        : 'Unknown ' + label + ' option "' + name + '"; use "' +
          replacement + '"',
    );
  }
}

function assertPositiveInteger(
  configuredValue: unknown,
  label: string,
  maximum = Number.MAX_SAFE_INTEGER,
): void {
  if (configuredValue !== undefined &&
    (typeof configuredValue !== 'number' ||
      !Number.isSafeInteger(configuredValue) || configuredValue < 1 ||
      configuredValue > maximum)) {
    throw new TypeError(`${label} must be a positive integer`);
  }
}

function assertNonNegativeInteger(
  configuredValue: unknown,
  label: string,
  maximum: number,
): void {
  if (configuredValue !== undefined &&
    (typeof configuredValue !== 'number' ||
      !Number.isSafeInteger(configuredValue) || configuredValue < 0 ||
      configuredValue > maximum)) {
    throw new TypeError(`${label} must be a non-negative integer`);
  }
}

export function validateServerOptions(options: IcebergServerOptions): void {
  assertAllowedOptions(
    options,
    'server',
    serverOptionNames,
    {
      requestTimeoutMs: 'limits.http.requestTimeoutMs',
      maxRequestBytes: 'limits.http.maxRequestBodyBytes',
      maxConcurrentRequests: 'limits.sql.maxConcurrentRequests',
      maxQueuedRequests: 'limits.sql.maxQueuedRequests',
      maxValidatedSnapshots: 'limits.metadata.maxValidatedSnapshots',
    },
  );
  if (typeof options.authenticate !== 'function') {
    throw new TypeError('authenticate must be a function');
  }
  if (options.authorize !== undefined &&
    typeof options.authorize !== 'function') {
    throw new TypeError('authorize must be a function');
  }
  if (
    !options.authorize &&
    !hasSharedBearerAuthorization(options.authenticate) &&
    !hasEnforcedResourceGrants(options.authorizationManagement)
  ) {
    throw new TypeError(
      'authorize or enforced resource grants are required when authenticate ' +
        'is not bearerToken()',
    );
  }
  if (options.sql !== undefined) {
    assertAllowedOptions(
      options.sql,
      'sql',
      ['enabled', 'writeEnabled', 'defaultNamespace'],
      {
        maxRequestBytes: 'limits.sql.maxRequestBodyBytes',
        timeoutMs: 'limits.sql.timeoutMs',
        maxConcurrentRequests: 'limits.sql.maxConcurrentRequests',
        maxQueuedRequests: 'limits.sql.maxQueuedRequests',
        limits: 'limits.sql.query',
      },
    );
  }
  if (options.idempotency !== undefined) {
    assertAllowedOptions(
      options.idempotency,
      'idempotency',
      ['store', 'keyLifetime', 'scope'],
    );
  }
  if (options.locking !== undefined) {
    assertAllowedOptions(
      options.locking,
      'locking',
      ['catalogLocation', 'catalogLocationSet'],
    );
    if (options.locking.catalogLocation !== undefined &&
      typeof options.locking.catalogLocation !== 'function') {
      throw new TypeError('locking.catalogLocation must be a function');
    }
    if (options.locking.catalogLocationSet !== undefined &&
      typeof options.locking.catalogLocationSet !== 'function') {
      throw new TypeError('locking.catalogLocationSet must be a function');
    }
  }
  if (
    options.scanPlanning !== undefined &&
    options.scanPlanning !== false
  ) {
    assertAllowedOptions(
      options.scanPlanning,
      'scanPlanning',
      ['store', 'batchSize', 'lifetimeMs', 'startSnapshotInclusive'],
    );
  }
  if (options.softDelete !== undefined && options.softDelete !== false) {
    assertAllowedOptions(options.softDelete, 'softDelete', ['retentionMs']);
    assertPositiveInteger(
      options.softDelete.retentionMs,
      'softDelete.retentionMs',
    );
  }
  if (
    options.authorizationManagement !== undefined &&
    options.authorizationManagement !== false
  ) {
    assertAllowedOptions(
      options.authorizationManagement,
      'authorizationManagement',
      [
        'registry',
        'grantStore',
        'catalogRoleStore',
        'auditStore',
        'enforceResourceGrants',
        'authorize',
        'resolveAuditPrincipal',
      ],
    );
  }
  createIdempotencyContext(options.catalog.warehouse, options.idempotency);
  if (options.loadStorageCredentials !== undefined &&
    typeof options.loadStorageCredentials !== 'function') {
    throw new TypeError('loadStorageCredentials must be a function');
  }
  if (options.signStorageRequest !== undefined &&
    typeof options.signStorageRequest !== 'function') {
    throw new TypeError('signStorageRequest must be a function');
  }
  validateAuthorizationManagementOptions(options.authorizationManagement);
  assertPositiveInteger(
    options.shutdownTimeoutMs,
    'shutdownTimeoutMs',
    2_147_483_647,
  );
  validateScanPlanningOptions(options.scanPlanning);
  validateServerLimits(options.limits);
  validateAllowedHosts(options.allowedHosts);
}

function hasEnforcedResourceGrants(
  management: IcebergServerOptions['authorizationManagement'],
): boolean {
  return isResourceGrantAuthorizationEnabled(management);
}

function validateServerLimitOptions(
  limits: NonNullable<IcebergServerOptions['limits']>,
): void {
  assertAllowedOptions(
    limits,
    'limits',
    ['http', 'rest', 'sql', 'metadata'],
  );
  if (limits.http !== undefined) {
    assertAllowedOptions(
      limits.http,
      'limits.http',
      ['maxRequestBodyBytes', 'requestTimeoutMs'],
    );
  }
  if (limits.rest !== undefined) {
    assertAllowedOptions(
      limits.rest,
      'limits.rest',
      ['defaultPageSize', 'maxPageSize', 'maxTransactionTables'],
    );
  }
  if (limits.sql !== undefined) {
    assertAllowedOptions(
      limits.sql,
      'limits.sql',
      [
        'maxRequestBodyBytes',
        'timeoutMs',
        'maxConcurrentRequests',
        'maxQueuedRequests',
        'query',
      ],
    );
  }
  if (limits.metadata !== undefined) {
    assertAllowedOptions(
      limits.metadata,
      'limits.metadata',
      ['maxValidatedSnapshots'],
    );
  }
  for (const [name, value] of Object.entries({
    http: limits.http,
    rest: limits.rest,
    sql: limits.sql,
    metadata: limits.metadata,
  })) {
    if (value !== undefined) {
      assertOptionsObject(value, `limits.${name}`);
    }
  }
}

function validateServerLimits(
  limits: IcebergServerOptions['limits'],
): void {
  if (limits === undefined) {
    return;
  }
  validateServerLimitOptions(limits);
  assertPositiveInteger(
    limits.http?.maxRequestBodyBytes,
    'limits.http.maxRequestBodyBytes',
  );
  assertPositiveInteger(
    limits.http?.requestTimeoutMs,
    'limits.http.requestTimeoutMs',
    2_147_483_647,
  );
  assertPositiveInteger(
    limits.rest?.defaultPageSize,
    'limits.rest.defaultPageSize',
  );
  assertPositiveInteger(
    limits.rest?.maxPageSize,
    'limits.rest.maxPageSize',
  );
  const maxPageSize = limits.rest?.maxPageSize ?? 1000;
  if (
    limits.rest?.defaultPageSize !== undefined &&
    limits.rest.defaultPageSize > maxPageSize
  ) {
    throw new TypeError(
      'limits.rest.defaultPageSize must not exceed limits.rest.maxPageSize',
    );
  }
  assertPositiveInteger(
    limits.sql?.maxRequestBodyBytes,
    'limits.sql.maxRequestBodyBytes',
  );
  assertPositiveInteger(
    limits.sql?.timeoutMs,
    'limits.sql.timeoutMs',
    2_147_483_647,
  );
  assertPositiveInteger(
    limits.sql?.maxConcurrentRequests,
    'limits.sql.maxConcurrentRequests',
    1024,
  );
  assertNonNegativeInteger(
    limits.sql?.maxQueuedRequests,
    'limits.sql.maxQueuedRequests',
    4096,
  );
  if (limits.sql?.query !== undefined) {
    const queryLimits = limits.sql.query;
    assertOptionsObject(queryLimits, 'limits.sql.query');
    validateSqlQueryLimits(queryLimits);
  }
  assertPositiveInteger(
    limits.rest?.maxTransactionTables,
    'limits.rest.maxTransactionTables',
    100_000,
  );
  assertPositiveInteger(
    limits.metadata?.maxValidatedSnapshots,
    'limits.metadata.maxValidatedSnapshots',
  );
}

function assertOptionsObject(
  value: unknown,
  label: string,
): asserts value is Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`${label} must be an options object`);
  }
}

function validateSqlQueryLimits(value: Record<string, unknown>): void {
  const names = new Set([
    'maxRecursionLevel',
    'maxRecursionRows',
    'maxResultRows',
    'maxWorkingMemoryBytes',
    'maxSqlLength',
    'maxSqlTokens',
    'maxScannedRows',
    'maxStringLength',
  ]);
  for (const [name, limit] of Object.entries(value)) {
    if (!names.has(name)) {
      throw new TypeError(`limits.sql.query: Unknown SQL limit: ${name}`);
    }
    if (name === 'maxWorkingMemoryBytes' && limit === null) {
      continue;
    }
    if (
      typeof limit !== 'number' || !Number.isSafeInteger(limit) || limit < 0
    ) {
      throw new TypeError(
        `limits.sql.query: ${name} must be a nonnegative safe integer`,
      );
    }
  }
}

function validateAuthorizationManagementOptions(
  management: IcebergServerOptions['authorizationManagement'],
): void {
  if (management === undefined || management === false) {
    return;
  }
  if (!management || typeof management !== 'object') {
    throw new TypeError('authorizationManagement must be options or false');
  }
  if (!management.registry || !management.grantStore ||
    !management.catalogRoleStore || !management.auditStore) {
    throw new TypeError(
      'authorizationManagement requires registry and authorization stores',
    );
  }
  validateAuthorizationManagementStores(management, true);
  if (management.authorize !== undefined &&
    typeof management.authorize !== 'function') {
    throw new TypeError('authorizationManagement.authorize must be a function');
  }
  if (management.enforceResourceGrants !== undefined &&
    typeof management.enforceResourceGrants !== 'boolean') {
    throw new TypeError(
      'authorizationManagement.enforceResourceGrants must be a boolean',
    );
  }
  if (management.enforceResourceGrants === true &&
    typeof management.grantStore?.isAllowed !== 'function') {
    throw new TypeError(
      'authorizationManagement.enforceResourceGrants requires a grantStore ' +
        'with isAllowed()',
    );
  }
  if (management.resolveAuditPrincipal !== undefined &&
    typeof management.resolveAuditPrincipal !== 'function') {
    throw new TypeError(
      'authorizationManagement.resolveAuditPrincipal must be a function',
    );
  }
}


function validateScanPlanningOptions(
  scanPlanning: IcebergServerOptions['scanPlanning'],
): void {
  if (scanPlanning === undefined || scanPlanning === false) {
    return;
  }
  if (!scanPlanning || typeof scanPlanning !== 'object') {
    throw new TypeError('scanPlanning must be an options object or false');
  }
  const store = scanPlanning.store;
  if (store !== undefined && (
    store === null || typeof store !== 'object' ||
    typeof Reflect.get(store, 'put') !== 'function' ||
    typeof Reflect.get(store, 'get') !== 'function' ||
    typeof Reflect.get(store, 'getTask') !== 'function' ||
    typeof Reflect.get(store, 'delete') !== 'function'
  )) {
    throw new TypeError(
      'scanPlanning.store must implement the scan plan store interface',
    );
  }
  assertPositiveInteger(
    scanPlanning.batchSize,
    'scanPlanning.batchSize',
    10_000,
  );
  assertPositiveInteger(
    scanPlanning.lifetimeMs,
    'scanPlanning.lifetimeMs',
    2_147_483_647,
  );
  if (scanPlanning.startSnapshotInclusive !== undefined &&
    typeof scanPlanning.startSnapshotInclusive !== 'boolean') {
    throw new TypeError(
      'scanPlanning.startSnapshotInclusive must be a boolean',
    );
  }
}

function validateAllowedHosts(
  allowedHosts: IcebergServerOptions['allowedHosts'],
): void {
  if (allowedHosts !== undefined &&
    (!allowedHosts.length ||
      allowedHosts.some((host) => normalizeHost(host) === undefined))) {
    throw new TypeError('allowedHosts must contain valid host names');
  }
}
