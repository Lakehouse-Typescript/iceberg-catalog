import * as icebergSql from 'iceberg-typescript/catalog-sql';

interface CatalogChangeEventContext {
  principal: { id: string };
  request: { id: string; method: string; path: string };
}

interface CatalogChangeEventContextRunner {
  <Value>(context: CatalogChangeEventContext, action: () => Value): Value;
}

const safeRequestMethods = new Set(['GET', 'HEAD', 'OPTIONS']);

function isCatalogChangeEventContextRunner(
  candidate: unknown,
): candidate is CatalogChangeEventContextRunner {
  return typeof candidate === 'function';
}

const candidate: unknown = Reflect.get(
  icebergSql,
  'runWithCatalogChangeEventContext',
);
const catalogChangeEventContextRunner =
  isCatalogChangeEventContextRunner(candidate) ? candidate : undefined;

export function runWithCatalogChangeEventContext<Value>(
  eventContext: CatalogChangeEventContext,
  action: () => Promise<Value>,
): Promise<Value> {
  if (safeRequestMethods.has(eventContext.request.method)) {
    return action();
  }
  return catalogChangeEventContextRunner
    ? Promise.resolve(catalogChangeEventContextRunner(eventContext, action))
    : action();
}
