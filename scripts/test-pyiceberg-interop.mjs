import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bearerToken, createSQLiteCatalogServer } from '../dist/index.js';
import { RestCatalog } from 'iceberg-typescript/rest';

const directory = await mkdtemp(join(tmpdir(), 'iceberg-pyiceberg-interop-'));
const warehouse = join(directory, 'warehouse');
const database = join(directory, 'catalog.sqlite');
const token = 'pyiceberg-interop-token-0123456789abcdef';
const pythonClient = String.raw`
import os
from importlib.metadata import version

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType

print(f"pyiceberg={version('pyiceberg')}; pyarrow={pa.__version__}")
catalog = load_catalog(
    "interop",
    type="rest",
    uri=os.environ["ICEBERG_CATALOG_URI"],
    token=os.environ["ICEBERG_CATALOG_TOKEN"],
)
namespace = "pyiceberg_interop"
identifier = f"{namespace}.events"
phase = os.environ["ICEBERG_INTEROP_PHASE"]
if phase == "create":
    catalog.create_namespace(namespace)
    table = catalog.create_table(
        identifier,
        schema=Schema(
            NestedField(
                field_id=1, name="id", field_type=IntegerType(), required=True
            ),
            NestedField(
                field_id=2, name="value", field_type=StringType(),
                required=False,
            ),
        ),
    )
    table.append(pa.Table.from_pylist([
        {"id": 1, "value": "from-pyiceberg"},
        {"id": 2, "value": "round-trip"},
    ], schema=table.schema().as_arrow()))
else:
    table = catalog.load_table(identifier)
    rows = table.scan().to_arrow().to_pylist()
    rows.sort(key=lambda row: row["id"])
    assert rows == [
        {"id": 1, "value": "from-pyiceberg"},
        {"id": 2, "value": "round-trip"},
        {"id": 3, "value": "from-typescript"},
    ], rows
    table.append(pa.Table.from_pylist([
        {"id": 4, "value": "back-to-typescript"},
    ], schema=table.schema().as_arrow()))
catalog.close()
print(f"PyIceberg completed {phase}")
`;

async function runPython(serverUrl, phase) {
  const child = spawn('python3', ['-c', pythonClient], {
    env: {
      ...process.env,
      ICEBERG_CATALOG_URI: serverUrl,
      ICEBERG_CATALOG_TOKEN: token,
      ICEBERG_INTEROP_PHASE: phase,
    },
    stdio: 'inherit',
  });
  const exitCode = await new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', resolve);
  });
  assert.equal(exitCode, 0, `PyIceberg ${phase} exited with code ${exitCode}`);
}

let server;
try {
  server = await createSQLiteCatalogServer({
    database,
    warehouse,
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const address = await server.listen(0, '127.0.0.1');
  const serverUrl = `http://127.0.0.1:${address.port}`;
  await runPython(serverUrl, 'create');

  const catalog = await RestCatalog.connect(serverUrl, {
    token,
    allowLocalFileIO: true,
  });
  const id = { namespace: ['pyiceberg_interop'], name: 'events' };
  const table = await catalog.loadTable(id);
  const rows = (await Array.fromAsync(table.scan())).sort(
    (left, right) => left.id - right.id,
  );
  assert.deepEqual(rows, [
    { id: 1, value: 'from-pyiceberg' },
    { id: 2, value: 'round-trip' },
  ]);
  await catalog.append(id, [{ id: 3, value: 'from-typescript' }]);
  await runPython(serverUrl, 'round-trip');
  const reloaded = await catalog.loadTable(id);
  const exchanged = (await Array.fromAsync(reloaded.scan())).sort(
    (left, right) => left.id - right.id,
  );
  assert.deepEqual(exchanged, [
    { id: 1, value: 'from-pyiceberg' },
    { id: 2, value: 'round-trip' },
    { id: 3, value: 'from-typescript' },
    { id: 4, value: 'back-to-typescript' },
  ]);
  process.stdout.write('Both clients read the exchanged rows\n');
} finally {
  await server?.close();
  await rm(directory, { recursive: true, force: true });
}
