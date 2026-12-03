// Shared helpers for the opt-in Lakekeeper workflows (cases 91-120).
//
// The workflows drive a running Lakekeeper stack (see `stack.mjs`) with the
// `iceberg-typescript` REST client and in-process `iceberg-sql` sessions, and
// mix it with this repository's catalog server on the same S3 store. Set
// LAKEKEEPER_STACK to the stack's state file; without it every case skips.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import {
  HeadObjectCommand,
  ListObjectsV2Command,
  S3Client,
} from '@aws-sdk/client-s3';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createS3FileIO } from 'iceberg-typescript/s3';
import { SqlSession, icebergRestCatalog } from 'iceberg-sql';
import {
  engineerToken,
  normalizeSqlRows,
  startLakehouse,
} from '../scenarios/lakehouse.mjs';

export * from '../scenarios/lakehouse.mjs';

export const stack = process.env.LAKEKEEPER_STACK
  ? JSON.parse(readFileSync(process.env.LAKEKEEPER_STACK, 'utf8'))
  : undefined;

/** `skip` option for `test()`: a reason when no stack is configured. */
export const skip = stack === undefined
  ? 'Set LAKEKEEPER_STACK to the state file written by stack.mjs'
  : false;

const credentials = () => ({
  accessKeyId: stack.s3.accessKey,
  secretAccessKey: stack.s3.secretKey,
});

function s3Options(signing) {
  return {
    endpoint: stack.s3.endpoint,
    pathStyle: true,
    region: stack.s3.region,
    ...(signing ? { remoteSigning: true } : { credentials: credentials() }),
  };
}

/**
 * Connects the REST client to a Lakekeeper warehouse. By default the client
 * holds no storage keys and asks Lakekeeper to sign every S3 request.
 */
export function connect(options = {}) {
  const { warehouse = 'scenarios', signing = true, ...rest } = options;
  return RestCatalog.connect(stack.lakekeeper.catalogUri, {
    warehouse,
    s3: s3Options(signing),
    ...rest,
  });
}

/** A namespace unique to one run, so reruns against one stack never clash. */
export function uniqueNamespace(label) {
  return [`${label}_${Date.now().toString(36)}_${randomBytes(3)
    .toString('hex')}`];
}

/** Attaches an in-process SQL session to one or more REST catalogs. */
export function sqlSession(attachments) {
  const session = new SqlSession();
  for (const [name, catalog, namespace] of attachments) {
    session.attachCatalog(name, icebergRestCatalog(catalog), namespace);
  }
  return session;
}

/** Runs a query and returns rows in the HTTP SQL value representation. */
export async function rows(session, query, parameters = []) {
  const result = await session.query(query, { parameters });
  return normalizeSqlRows(result.rows);
}

export async function execute(session, statement, parameters = []) {
  return session.execute(statement, { parameters });
}

export const s3 = stack && new S3Client({
  endpoint: stack.s3.endpoint,
  region: stack.s3.region,
  forcePathStyle: true,
  credentials: credentials(),
});

function key(location) {
  const prefix = `s3://${stack.s3.bucket}/`;
  assert.ok(location.startsWith(prefix), `${location} is outside the bucket`);
  return location.slice(prefix.length);
}

export async function objectExists(location) {
  try {
    await s3.send(new HeadObjectCommand({
      Bucket: stack.s3.bucket, Key: key(location),
    }));
    return true;
  } catch (error) {
    if (error?.$metadata?.httpStatusCode === 404 ||
      error?.name === 'NotFound') {
      return false;
    }
    throw error;
  }
}

/** Lists every object key under an `s3://` location. */
export async function listObjects(location) {
  const prefix = key(location.endsWith('/') ? location : `${location}/`);
  const keys = [];
  let token;
  do {
    const page = await s3.send(new ListObjectsV2Command({
      Bucket: stack.s3.bucket, Prefix: prefix, ContinuationToken: token,
    }));
    keys.push(...(page.Contents ?? []).map(({ Key }) => Key));
    token = page.NextContinuationToken;
  } while (token);
  return keys;
}

/** Calls the Lakekeeper management API and returns the decoded body. */
export async function management(path, init = {}) {
  const response = await fetch(
    `${stack.lakekeeper.baseUri}/management/v1${path}`,
    {
      ...init,
      headers: { 'content-type': 'application/json', ...init.headers },
      ...(init.body !== undefined && { body: JSON.stringify(init.body) }),
    },
  );
  const text = await response.text();
  return {
    status: response.status,
    body: text ? JSON.parse(text) : undefined,
  };
}

export function warehouseId(name = 'scenarios') {
  return stack.lakekeeper.warehouses[name];
}

/**
 * Starts this repository's catalog server with its warehouse in the same S3
 * bucket as Lakekeeper, so tables can move between the two catalogs.
 */
export async function startS3Catalog(
  t, { root = 'iceberg-catalog', exact = false } = {},
) {
  // `exact` makes `root` itself the warehouse, for example Lakekeeper's own
  // warehouse prefix when this catalog must adopt Lakekeeper's tables.
  const prefix = exact ? root : `${root}/ic-${Date.now().toString(36)}-` +
    randomBytes(3).toString('hex');
  const lake = await startLakehouse(t, {
    warehouse: `s3://${stack.s3.bucket}${prefix ? `/${prefix}` : ''}`,
    fileIO: createS3FileIO({
      endpoint: stack.s3.endpoint,
      pathStyle: true,
      region: stack.s3.region,
      credentials: credentials(),
    }),
  });
  const connectS3 = (options = {}) => RestCatalog.connect(lake.base, {
    token: engineerToken,
    s3: s3Options(false),
    ...options,
  });
  return { lake, connect: connectS3, prefix };
}

/**
 * Creates a dedicated Lakekeeper warehouse in the stack's bucket, for cases
 * that change warehouse-wide settings such as deletion or format policies.
 */
export async function createWarehouse(label, settings = {}) {
  const name = `${label}-${Date.now().toString(36)}-` +
    randomBytes(2).toString('hex');
  const { status, body } = await management('/warehouse', {
    method: 'POST',
    body: {
      'warehouse-name': name,
      'storage-profile': {
        type: 's3',
        bucket: stack.s3.bucket,
        'key-prefix': name,
        region: stack.s3.region,
        endpoint: stack.s3.endpoint,
        'path-style-access': true,
        flavor: 's3-compat',
        'sts-enabled': false,
      },
      'storage-credential': {
        type: 's3',
        'credential-type': 'access-key',
        'aws-access-key-id': stack.s3.accessKey,
        'aws-secret-access-key': stack.s3.secretKey,
      },
      'delete-profile': { type: 'hard' },
      ...settings,
    },
  });
  assert.ok(status < 300,
    `warehouse ${name}: ${status} ${JSON.stringify(body)}`);
  return { name, id: body['warehouse-id'] ?? body.id };
}
