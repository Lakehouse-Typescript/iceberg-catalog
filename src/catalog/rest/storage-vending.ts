import type { DeepReadonly } from 'iceberg-typescript';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import {
  parseMetadata,
  stringifyIcebergJson,
} from 'iceberg-typescript/metadata';
import type { StorageCredential } from 'iceberg-typescript/rest';
import type { TableIdentifier } from 'iceberg-typescript/sql';
import type { NamespaceRouteContext } from './context.js';
import { HttpError } from '../../shared/http-utils.js';
import {
  defaultNamespaceSeparator,
  tableResponse,
} from './route-utils.js';
import { createServerFetchRequest } from './server-rest-bridge.js';

export function requestedVendedCredentials(
  context: NamespaceRouteContext,
): boolean {
  const rawValue = context.request.headers['x-iceberg-access-delegation'];
  const values = (Array.isArray(rawValue) ? rawValue.join(',') : rawValue ?? '')
    .split(',')
    .map((value) => value.trim().toLowerCase());
  return values.includes('vended-credentials') && !values.includes('none');
}

function refreshEndpoint(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
): string {
  const namespace = identifier.namespace
    .map(encodeURIComponent)
    .join(encodeURIComponent(defaultNamespaceSeparator));
  const parts = [
    'v1',
    ...(context.options.prefix ? [context.options.prefix] : []),
    'namespaces',
    namespace,
    'tables',
    encodeURIComponent(identifier.name),
    'credentials',
  ];
  return '/' + parts.map((part, index) =>
    index === 3 || index === 5 ? part : encodeURIComponent(part)
  ).join('/');
}

function credentialRefreshConfig(
  endpoint: string,
  credentials: readonly StorageCredential[],
): Record<string, string> {
  const config: Record<string, string> = {
    'client.refresh-credentials-endpoint': endpoint,
  };
  if (credentials.some((credential) =>
    credential.config['s3.session-token'] !== undefined
  )) {
    config['s3.client.refresh-credentials-endpoint'] = endpoint;
  }
  if (credentials.some((credential) =>
    credential.config['gcs.oauth2.token'] !== undefined
  )) {
    config['gcs.oauth2.refresh-credentials-endpoint'] = endpoint;
  }
  if (credentials.some((credential) =>
    Object.keys(credential.config).some((key) =>
      key.startsWith('adls.sas-token.')
    )
  )) {
    config['adls.refresh-credentials-endpoint'] = endpoint;
  }
  return config;
}

export async function tableResponseWithStorageCredentials(
  context: NamespaceRouteContext,
  identifier: TableIdentifier,
  metadata: DeepReadonly<TableMetadata>,
  metadataLocation?: string,
): Promise<Record<string, unknown>> {
  const base = tableResponse(metadata, metadataLocation);
  const baseConfig = {
    ...base.config,
    ...(context.options.signStorageRequest && {
      's3.remote-signing-enabled': 'true',
    }),
  };
  const response = { ...base, config: baseConfig };
  const vendor = context.options.loadStorageCredentials;
  if (!vendor || !requestedVendedCredentials(context)) {
    return response;
  }
  const credentials = await vendor({
    request: createServerFetchRequest(context),
    identifier,
    metadata: parseMetadata(stringifyIcebergJson(metadata)),
    access: 'read-write',
  });
  if (credentials.length === 0) {
    throw new HttpError(
      501,
      'Storage credential vending did not return table credentials',
      'UnsupportedOperationException',
    );
  }
  return {
    ...response,
    config: {
      ...response.config,
      ...credentialRefreshConfig(
        refreshEndpoint(context, identifier),
        credentials,
      ),
    },
    'storage-credentials': credentials,
  };
}
