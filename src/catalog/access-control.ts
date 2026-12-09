import { HttpError } from '../shared/http-utils.js';
import type { TableIdentifier } from 'iceberg-typescript/catalog-sql';
import type {
  CatalogAction,
  IcebergServerOptions,
  ResourceAuthorizer,
  CatalogResource,
} from './types.js';

const authorizationConcurrency = 16;

export function resourceGrantOperations(
  authorize: ResourceAuthorizer,
): Pick<ResourceAuthorizer, 'removeResourceGrants' | 'renameResourceGrants'> {
  const removeResourceGrants = authorize.removeResourceGrants;
  const renameResourceGrants = authorize.renameResourceGrants;
  return {
    ...(removeResourceGrants && {
      removeResourceGrants: (resource) => removeResourceGrants(resource),
    }),
    ...(renameResourceGrants && {
      renameResourceGrants: (from, to) => renameResourceGrants(from, to),
    }),
  };
}

export function hasResourceAuthorization(
  options: Pick<IcebergServerOptions, 'authorize' | 'authorizationManagement'>,
): boolean {
  return Boolean(options.authorize) ||
    isResourceGrantAuthorizationEnabled(options.authorizationManagement);
}

export function isResourceGrantAuthorizationEnabled(
  management: IcebergServerOptions['authorizationManagement'],
): boolean {
  if (management === undefined || management === false) {
    return false;
  }
  if (management.enforceResourceGrants !== undefined) {
    return management.enforceResourceGrants;
  }
  return typeof management.grantStore?.isAllowed === 'function';
}

export async function canAuthorize(
  authorize: ResourceAuthorizer,
  resource: CatalogResource,
  action: CatalogAction = 'read',
  grantAction?: string,
): Promise<boolean> {
  try {
    await authorize(action, resource, grantAction);
    return true;
  } catch (error) {
    if (error instanceof HttpError && error.status === 403) {
      return false;
    }
    throw error;
  }
}

export async function authorizeReadOrWrite(
  authorize: ResourceAuthorizer,
  identifier: TableIdentifier,
  grantAction?: string,
): Promise<boolean> {
  const resource: CatalogResource = { kind: 'table', identifier };
  if (await canAuthorize(authorize, resource, 'read', grantAction)) {
    return true;
  }
  return await canAuthorize(authorize, resource, 'write', grantAction);
}

export async function filterAuthorized<T>(
  values: readonly T[],
  isAuthorized: (candidate: T) => Promise<boolean>,
  options: { start?: number; maximum?: number } = {},
): Promise<T[]> {
  const start = options.start ?? 0;
  const maximum = options.maximum ?? Number.POSITIVE_INFINITY;
  const visible: T[] = [];
  let offset = start;
  while (offset < values.length && visible.length < maximum) {
    const batch = values.slice(
      offset,
      offset + authorizationConcurrency,
    );
    const outcomes = await Promise.allSettled(batch.map(isAuthorized));
    for (let index = 0; index < outcomes.length; index += 1) {
      const outcome = outcomes[index];
      if (outcome?.status === 'rejected') {
        throw outcome.reason;
      }
      if (outcome?.status !== 'fulfilled' || !outcome.value ||
        visible.length >= maximum) {
        continue;
      }
      const authorizedValue = batch[index];
      if (authorizedValue !== undefined) {
        visible.push(authorizedValue);
      }
    }
    offset += batch.length;
  }
  return visible;
}
