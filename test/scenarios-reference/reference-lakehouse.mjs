// Shared harness for data-engineering and edge-case tests on the reference
// stack: Apache Polaris and Apache Spark with the Iceberg Java runtime.
//
// Start the stack once with `node test/reference/stack.mjs <state-file>` and
// run either suite with ICEBERG_REFERENCE_STACK=<state-file>. The shared
// helper functions come from test/scenarios/lakehouse.mjs.
//
// Each test gets its own Polaris catalog (an isolated warehouse on local
// FILE storage). SQL goes to the Spark shim, which registers that catalog in
// a fresh Spark session for every statement and selects the namespace given
// in the request, like the catalog's `POST /v1/sql` route.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { SqlSession, icebergRestCatalog } from 'iceberg-sql';
import { decodeSqlValue } from '../scenarios/lakehouse.mjs';

export {
  collect,
  decodeSqlValue,
  epochDay,
  isoDate,
  mapLimit,
  money,
  namespacePath,
  normalizeSqlRows,
  seededRandom,
  sqlDate,
  sqlTimestamp,
  units,
} from '../scenarios/lakehouse.mjs';

const stackFile = process.env.ICEBERG_REFERENCE_STACK;

/** `skip` option for reference workflows when the stack is not running. */
export const referenceSkip = stackFile
  ? false
  : 'Start test/reference/stack.mjs and set ICEBERG_REFERENCE_STACK';

let stackState;
async function stack() {
  stackState ??= JSON.parse(await readFile(stackFile, 'utf8'));
  return stackState;
}

function encodeParameter(value) {
  return typeof value === 'bigint'
    ? { $type: 'bigint', value: value.toString() }
    : value;
}

const tokenCache = new Map();

/** Fetches (and caches) an OAuth client-credentials token from Polaris. */
export async function polarisToken(state, clientId, clientSecret,
  scope = 'PRINCIPAL_ROLE:ALL') {
  const key = `${clientId}\u0000${clientSecret}\u0000${scope}`;
  const cached = tokenCache.get(key);
  if (cached && cached.expiresAt > Date.now() + 60_000) {
    return cached.token;
  }
  const response = await fetch(`${state.polaris}/api/catalog/v1/oauth/tokens`, {
    method: 'POST',
    headers: {
      authorization: 'Basic ' +
        Buffer.from(`${clientId}:${clientSecret}`).toString('base64'),
      'polaris-realm': state.realm,
    },
    body: new URLSearchParams({ grant_type: 'client_credentials', scope }),
  });
  const body = await response.json();
  assert.equal(response.status, 200, JSON.stringify(body));
  tokenCache.set(key, {
    token: body.access_token,
    expiresAt: Date.now() + (body.expires_in ?? 3_600) * 1_000,
  });
  return body.access_token;
}

class ReferenceLakehouse {
  constructor(state, catalogName, warehouse, adminToken) {
    this.state = state;
    this.catalogName = catalogName;
    this.warehouse = warehouse;
    this.adminToken = adminToken;
    this.base = state.polaris;
    this.serverErrors = [];
    this.engine = 'spark';
  }

  /** Request headers; pass `null` or `undefined` to send no token. */
  headers(token, extra = {}) {
    return {
      ...(token != null && { authorization: `Bearer ${token}` }),
      'polaris-realm': this.state.realm,
      'content-type': 'application/json',
      ...extra,
    };
  }

  async #request(url, method, body, options = {}) {
    const response = await fetch(url, {
      method,
      headers: this.headers(
        'token' in options ? options.token : this.adminToken,
        options.headers,
      ),
      ...(body !== undefined && {
        body: typeof body === 'string' ? body : stringifyIcebergJson(body),
      }),
    });
    const text = await response.text();
    if (response.status >= 500) {
      this.serverErrors.push({ path: url, status: response.status, text });
    }
    let parsed;
    try {
      parsed = text ? parseIcebergJson(text) : undefined;
    } catch {
      parsed = text;
    }
    return { status: response.status, headers: response.headers, body: parsed };
  }

  /**
   * Sends an Iceberg REST request. `/v1/...` paths are rewritten to this
   * workflow's Polaris catalog prefix, like a client that read the prefix
   * from `GET /v1/config?warehouse=<catalog>`.
   */
  rest(method, path, body, options = {}) {
    let target = path;
    if (path.startsWith('/v1/') && !path.startsWith('/v1/config') &&
      !path.startsWith('/v1/oauth')) {
      target = `/v1/${encodeURIComponent(this.catalogName)}${path.slice(3)}`;
    }
    return this.#request(
      `${this.base}/api/catalog${target}`, method, body, options,
    );
  }

  /** Calls the Polaris management API (`/api/management/v1`). */
  management(method, path, body, options = {}) {
    return this.#request(
      `${this.base}/api/management/v1${path}`, method, body, options,
    );
  }

  /** Calls the Polaris catalog extensions (`/api/catalog/polaris/v1`). */
  polaris(method, path, body, options = {}) {
    return this.#request(
      `${this.base}/api/catalog/polaris/v1/` +
        `${encodeURIComponent(this.catalogName)}${path}`,
      method, body, options,
    );
  }

  /** Fully qualified Spark identifier for a table in this catalog. */
  qualified(namespace, name) {
    return [this.catalogName, ...namespace, ...(name ? [name] : [])]
      .map((part) => `\`${part.replaceAll('`', '``')}\``)
      .join('.');
  }

  async sqlRequest(query, options = {}) {
    const token = options.token ?? this.adminToken;
    return await fetch(`${this.state.spark}/sql`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        ...(options.accept && { accept: options.accept }),
      },
      body: JSON.stringify({
        query,
        mode: options.mode ?? 'query',
        catalog: this.catalogName,
        catalogConf: {
          type: 'rest',
          uri: `${this.base}/api/catalog`,
          warehouse: this.catalogName,
          token,
          'cache-enabled': 'false',
          'header.Polaris-Realm': this.state.realm,
          ...options.catalogConf,
        },
        sparkConf: options.sparkConf ?? {},
        setup: options.setup ?? [],
        namespace: options.namespace ?? ['default'],
        parameters: (options.parameters ?? []).map(encodeParameter),
      }),
    });
  }

  async #sqlBody(query, options) {
    const response = await this.sqlRequest(query, options);
    const body = await response.json();
    if (response.status >= 500) {
      this.serverErrors.push({
        path: '/sql', status: response.status, message: body.error?.message,
      });
    }
    return { response, body };
  }

  /** Runs a query on Spark and returns decoded rows. */
  async query(query, options = {}) {
    const { response, body } = await this.#sqlBody(query, options);
    assert.equal(
      response.status,
      200,
      `Spark SQL failed: ${query}\n${JSON.stringify(body)}`,
    );
    return {
      columns: body.columns.map(({ name }) => name),
      types: body.columns.map(({ type }) => type),
      rows: decodeSqlValue(body.rows),
    };
  }

  async rows(query, options = {}) {
    return (await this.query(query, options)).rows;
  }

  /** Runs a statement on Spark; returns `{ rows }` (Spark has no counts). */
  async execute(query, options = {}) {
    const { response, body } = await this.#sqlBody(query, {
      ...options, mode: 'execute',
    });
    assert.equal(
      response.status,
      200,
      `Spark SQL statement failed: ${query}\n${JSON.stringify(body)}`,
    );
    return { kind: 'spark', rows: decodeSqlValue(body.rows) };
  }

  /** Returns the status and error body of a rejected Spark statement. */
  async sqlFailure(query, options = {}) {
    const { response, body } = await this.#sqlBody(query, options);
    assert.notEqual(response.status, 200, `Expected ${query} to fail`);
    return { status: response.status, error: body.error };
  }

  /** NDJSON frames (the shim buffers the result; this is not streaming). */
  async stream(query, options = {}) {
    const response = await this.sqlRequest(query, {
      ...options, accept: 'application/x-ndjson',
    });
    assert.equal(response.status, 200);
    return (await response.text())
      .split('\n')
      .filter(Boolean)
      .map((line) => decodeSqlValue(JSON.parse(line)));
  }

  /** Connects an `iceberg-typescript` REST client to this Polaris catalog. */
  connect(options = {}) {
    return RestCatalog.connect(`${this.base}/api/catalog`, {
      token: this.adminToken,
      warehouse: this.catalogName,
      headers: { 'polaris-realm': this.state.realm },
      allowLocalFileIO: true,
      ...options,
    });
  }

  /** Attaches an in-process `iceberg-sql` session to a REST client. */
  clientSql(catalog, namespace) {
    return new SqlSession().attachCatalog(
      'lake',
      icebergRestCatalog(catalog),
      namespace,
    );
  }

  /**
   * Creates a Polaris principal with a principal role bound to catalog
   * roles that hold the given privileges, and returns its token.
   * `grants` entries look like `{ type: 'namespace', namespace: ['gold'],
   * privilege: 'TABLE_READ_DATA' }` or `{ type: 'catalog', privilege }`.
   * Principals are global in Polaris, so the name is prefixed with the
   * workflow's catalog name.
   */
  async principal(shortName, grants) {
    const name = `${this.catalogName}_${shortName}`;
    const created = await this.management('POST', '/principals', {
      principal: { name },
    });
    assert.equal(created.status, 201, JSON.stringify(created.body));
    const { clientId, clientSecret } = created.body.credentials;
    const role = `${name}_role`;
    const catalogRole = `${name}_catalog_role`;
    const roles = `/catalogs/${this.catalogName}/catalog-roles`;
    for (const [method, path, body] of [
      ['POST', '/principal-roles', { principalRole: { name: role } }],
      ['POST', roles, { catalogRole: { name: catalogRole } }],
      ['PUT', `/principals/${name}/principal-roles`,
        { principalRole: { name: role } }],
      ['PUT', `/principal-roles/${role}/catalog-roles/${this.catalogName}`,
        { catalogRole: { name: catalogRole } }],
    ]) {
      const response = await this.management(method, path, body);
      assert.ok(response.status < 300,
        `${method} ${path}: ${JSON.stringify(response.body)}`);
    }
    for (const grant of grants) {
      const response = await this.management(
        'PUT', `${roles}/${catalogRole}/grants`, { grant },
      );
      assert.ok(response.status < 300,
        `grant ${JSON.stringify(grant)}: ${JSON.stringify(response.body)}`);
    }
    return {
      name,
      clientId,
      clientSecret,
      token: await polarisToken(this.state, clientId, clientSecret),
    };
  }

  takeServerErrors() {
    return this.serverErrors.splice(0);
  }

  assertNoServerErrors() {
    assert.deepEqual(
      this.takeServerErrors().map(({ path, status }) => ({ path, status })),
      [],
      'The reference stack returned unexpected server errors',
    );
  }
}

/**
 * Creates an isolated Polaris catalog for one workflow and returns a
 * harness bound to it. `catalogProperties` adds Polaris catalog properties.
 */
export async function startReferenceLakehouse(t, options = {}) {
  const state = await stack();
  const adminToken = await polarisToken(
    state, state.clientId, state.clientSecret,
  );
  const catalogName = options.catalogName ??
    `${options.catalogPrefix ?? 'sc'}_` +
      randomUUID().replaceAll('-', '').slice(0, 16);
  const warehouse = join(state.warehouses, catalogName);
  await mkdir(warehouse, { recursive: true });
  const location = `file://${warehouse}`;
  const response = await fetch(`${state.polaris}/api/management/v1/catalogs`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${adminToken}`,
      'polaris-realm': state.realm,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      catalog: {
        name: catalogName,
        type: 'INTERNAL',
        readOnly: false,
        properties: {
          'default-base-location': location,
          ...options.catalogProperties,
        },
        storageConfigInfo: {
          storageType: 'FILE',
          allowedLocations: [location],
        },
      },
    }),
  });
  assert.equal(response.status, 201, await response.text());
  t.after(async () => {
    await rm(warehouse, { recursive: true, force: true });
  });
  return new ReferenceLakehouse(state, catalogName, warehouse, adminToken);
}
