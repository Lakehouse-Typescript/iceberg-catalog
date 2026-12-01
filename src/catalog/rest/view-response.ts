import { parseViewMetadata } from 'iceberg-typescript/catalog-metadata';
import type { ViewMetadata } from 'iceberg-typescript/catalog-metadata';
import { localFileIO } from 'iceberg-typescript/storage';
import { HttpError, sendJson } from '../../shared/http-utils.js';
import type { CatalogViewBackend } from '../types.js';
import type { NamespaceRouteContext } from './context.js';
import { noSuchResource } from './route-utils.js';

const maximumViewMetadataBytes = 64 * 1024 * 1024;

export async function readViewMetadata(
  context: NamespaceRouteContext,
  metadataLocation: string,
): Promise<ViewMetadata> {
  const fileIO = context.options.fileIO ?? localFileIO;
  try {
    const size = await fileIO.size?.(metadataLocation, context.signal);
    if (size !== undefined && size > BigInt(maximumViewMetadataBytes)) {
      throw new HttpError(
        413,
        'View metadata file is too large',
        'PayloadTooLargeException',
      );
    }
    const bytes = await fileIO.read(metadataLocation, context.signal);
    return parseViewMetadata(bytes);
  } catch (error) {
    noSuchResource(error, 'NoSuchViewException', 'View metadata');
  }
}

export function sendView(
  context: NamespaceRouteContext,
  status: number,
  view: Awaited<ReturnType<CatalogViewBackend['loadView']>>,
): void {
  sendJson(context.response, status, {
    metadata: view.metadata,
    'metadata-location': view.metadataLocation,
    config: {},
  }, true);
}
