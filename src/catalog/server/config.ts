import { unknownEntries } from '../../shared/value-utils.js';
import type { IcebergServerOptions } from '../types.js';
import { normalizeHost } from './host.js';
import { createIdempotencyContext } from '../rest/idempotency.js';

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
    options.requestTimeoutMs,
    'requestTimeoutMs',
    2_147_483_647,
  );
  assertPositiveInteger(
    options.shutdownTimeoutMs,
    'shutdownTimeoutMs',
    2_147_483_647,
  );
  assertPositiveInteger(options.maxValidatedSnapshots, 'maxValidatedSnapshots');
  validateScanPlanningOptions(options.scanPlanning);
  validateSqlOptions(options.sql);
  validateRequestSizes(options.maxRequestBytes, options.sql?.maxRequestBytes);
  validateAllowedHosts(options.allowedHosts);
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
  if (management.authorize !== undefined &&
    typeof management.authorize !== 'function') {
    throw new TypeError('authorizationManagement.authorize must be a function');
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

function validateSqlOptions(sql: IcebergServerOptions['sql']): void {
  assertPositiveInteger(
    sql?.maxConcurrentRequests,
    'SQL maxConcurrentRequests',
    1024,
  );
  assertNonNegativeInteger(
    sql?.maxQueuedRequests,
    'SQL maxQueuedRequests',
    4096,
  );
  assertPositiveInteger(sql?.timeoutMs, 'SQL timeoutMs', 2_147_483_647);
  for (const [key, limit] of unknownEntries(sql?.limits ?? {})) {
    assertPositiveInteger(limit, `SQL ${key}`);
  }
}

function validateRequestSizes(
  maximumRequestBytes: number | undefined,
  sqlMaximumRequestBytes: number | undefined,
): void {
  for (const [key, requestSize] of Object.entries({
    maxRequestBytes: maximumRequestBytes,
    sqlMaxRequestBytes: sqlMaximumRequestBytes,
  })) {
    assertPositiveInteger(requestSize, key);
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
