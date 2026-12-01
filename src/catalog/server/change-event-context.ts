import * as icebergSql from 'iceberg-typescript/sql';

interface CatalogChangeEventContext {
  principal: { id: string };
  request: { id: string; method: string; path: string };
}

interface CatalogChangeEventContextRunner {
  <Value>(context: CatalogChangeEventContext, action: () => Value): Value;
}

function isCatalogChangeEventContextRunner(
  candidate: unknown,
): candidate is CatalogChangeEventContextRunner {
  return typeof candidate === 'function';
}

export async function runWithCatalogChangeEventContext<Value>(
  eventContext: CatalogChangeEventContext,
  action: () => Promise<Value>,
): Promise<Value> {
  const runner: unknown = Reflect.get(
    icebergSql,
    'runWithCatalogChangeEventContext',
  );
  if (isCatalogChangeEventContextRunner(runner)) {
    return await runner(eventContext, action);
  }
  return await action();
}
