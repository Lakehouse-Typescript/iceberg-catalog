import {
  bearerToken,
  createSQLiteCatalogServer,
  engineerToken,
} from '../scenarios-stack-game-day/harness.mjs';

const [database, warehouse, port] = process.argv.slice(2);
const server = await createSQLiteCatalogServer({
  database,
  warehouse,
  authenticate: bearerToken(engineerToken),
  authorizationManagement: { authorize: async () => true },
  sql: { writeEnabled: true },
  logger(entry) {
    if (entry.level === 'error') {
      console.error(entry);
    }
  },
});
const address = await server.listen(Number(port), '127.0.0.1');
process.send({ port: address.port });
