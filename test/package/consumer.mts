import {
  bearerToken, createSQLiteCatalogServer, type SQLiteCatalogServerOptions,
} from 'iceberg-catalog';
import { RestCatalog } from 'iceberg-typescript/rest';

const options = {
  database: 'catalog.sqlite',
  warehouse: 'warehouse',
  authenticate: bearerToken('consumer-example-token-0123456789'),
  sql: { writeEnabled: true },
} satisfies SQLiteCatalogServerOptions;

const server = await createSQLiteCatalogServer(options);
const { port } = await server.listen(0, '127.0.0.1');
await RestCatalog.connect(`http://127.0.0.1:${port}`);
