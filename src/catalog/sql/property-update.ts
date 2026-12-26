interface ParsedPropertyValue {
  value: string;
  end: number;
}

export interface SqlPropertyUpdate {
  identifier: { namespace: string[]; name: string };
  properties: Record<string, string>;
}

const guardedWritePathProperties = new Set([
  'write.metadata.path',
  'write.data.path',
  'write.object-storage.path',
  'write.folder-storage.path',
]);

function skipSqlWhitespace(source: string, start: number): number {
  let index = start;
  while (/\s/u.test(source[index] ?? '')) {
    index += 1;
  }
  return index;
}

function readSqlValue(
  source: string,
  start: number,
  allowBare: boolean,
  allowDots = false,
): ParsedPropertyValue | undefined {
  const quote = source[start];
  if (quote === "'" || quote === '"' || quote === '`') {
    let value = '';
    for (let index = start + 1; index < source.length; index += 1) {
      const character = source[index];
      if (character === quote) {
        if (source[index + 1] === quote) {
          value += quote;
          index += 1;
          continue;
        }
        return { value, end: index + 1 };
      }
      value += character;
    }
    return;
  }
  if (!allowBare) {
    return;
  }
  const bare = (allowDots
    ? /^[A-Za-z_][A-Za-z0-9_$.-]*/u
    : /^[A-Za-z_][A-Za-z0-9_$-]*/u).exec(source.slice(start));
  return bare?.[0]
    ? { value: bare[0], end: start + bare[0].length }
    : undefined;
}

function parseSqlPropertyPairs(
  source: string,
): Record<string, string> | undefined {
  const properties: Record<string, string> = {};
  let index = 0;
  while (index < source.length) {
    index = skipSqlWhitespace(source, index);
    const key = readSqlValue(source, index, true, true);
    if (!key) {
      return;
    }
    index = skipSqlWhitespace(source, key.end);
    if (source[index] !== '=') {
      return;
    }
    index = skipSqlWhitespace(source, index + 1);
    const value = readSqlValue(source, index, false);
    if (!value) {
      return;
    }
    properties[key.value] = value.value;
    index = skipSqlWhitespace(source, value.end);
    if (index === source.length) {
      return properties;
    }
    if (source[index] !== ',') {
      return;
    }
    index += 1;
  }
  return Object.keys(properties).length ? properties : undefined;
}

function readSqlKeyword(
  source: string,
  start: number,
  keyword: string,
): number | undefined {
  const end = start + keyword.length;
  if (source.slice(start, end).toUpperCase() !== keyword) {
    return;
  }
  const next = source[end];
  if (next !== undefined && /[A-Za-z0-9_$]/u.test(next)) {
    return;
  }
  return end;
}

function consumeSqlKeyword(
  source: string,
  start: number,
  keyword: string,
): number | undefined {
  const end = readSqlKeyword(source, start, keyword);
  if (end === undefined) {
    return;
  }
  const next = skipSqlWhitespace(source, end);
  return next === end ? undefined : next;
}

function propertyListEnd(source: string, start: number): number | undefined {
  let depth = 1;
  let quote: string | undefined;
  for (let index = start; index < source.length; index += 1) {
    const character = source[index];
    if (quote !== undefined) {
      if (character === quote) {
        if (source[index + 1] === quote) {
          index += 1;
        } else {
          quote = undefined;
        }
      }
      continue;
    }
    if (character === "'" || character === '"' || character === '`') {
      quote = character;
    } else if (character === '(') {
      depth += 1;
    } else if (character === ')') {
      depth -= 1;
      if (depth === 0) {
        return index;
      }
    }
  }
  return;
}

function readTablePath(
  sql: string,
  start: number,
): { path: string[]; next: number } | undefined {
  const path: string[] = [];
  let index = start;
  while (index >= 0) {
    const part = readSqlValue(sql, index, true);
    if (!part) {
      return;
    }
    path.push(part.value);
    const next = skipSqlWhitespace(sql, part.end);
    if (sql[next] === '.') {
      index = skipSqlWhitespace(sql, next + 1);
      continue;
    }
    if (next === part.end && sql[next] !== '(') {
      return;
    }
    return { path, next };
  }
}

function readWritePathProperties(
  sql: string,
  start: number,
): Record<string, string> | undefined {
  let index = consumeSqlKeyword(sql, start, 'SET') ?? -1;
  if (index < 0) {
    return;
  }
  index = consumeSqlKeyword(sql, index, 'TBLPROPERTIES') ?? -1;
  if (index < 0) {
    return;
  }
  index = skipSqlWhitespace(sql, index);
  if (sql[index] !== '(') {
    return;
  }
  const propertiesStart = index + 1;
  const propertiesEnd = propertyListEnd(sql, propertiesStart);
  if (propertiesEnd === undefined) {
    return;
  }
  let trailing = skipSqlWhitespace(sql, propertiesEnd + 1);
  if (sql[trailing] === ';') {
    trailing = skipSqlWhitespace(sql, trailing + 1);
  }
  if (trailing !== sql.length) {
    return;
  }
  return parseSqlPropertyPairs(sql.slice(propertiesStart, propertiesEnd));
}

/** Scheduling hint only. The session still parses and authorizes the SQL. */
export function sqlInsertLockKey(
  sql: string,
  defaults: readonly string[],
): string | undefined {
  const into = consumeSqlKeyword(sql, skipSqlWhitespace(sql, 0), 'INSERT');
  if (into === undefined) {
    return;
  }
  const start = consumeSqlKeyword(sql, into, 'INTO');
  if (start === undefined) {
    return;
  }
  const table = readTablePath(sql, start);
  if (!table) {
    return;
  }
  const parts = table.path;
  if (parts.length > 1 && parts[0]?.toLowerCase() === 'iceberg') {
    parts.shift();
  }
  if (parts.length === 1) {
    parts.unshift(...defaults);
  }
  return 'sql-insert:' + JSON.stringify(parts.map(part => part.toLowerCase()));
}

export function parseSqlPropertyUpdate(
  sql: string,
): SqlPropertyUpdate | undefined {
  let index = skipSqlWhitespace(sql, 0);
  index = consumeSqlKeyword(sql, index, 'ALTER') ?? -1;
  if (index < 0) {
    return;
  }
  index = consumeSqlKeyword(sql, index, 'TABLE') ?? -1;
  if (index < 0) {
    return;
  }
  const table = readTablePath(sql, index);
  if (!table) {
    return;
  }
  const properties = readWritePathProperties(sql, table.next);
  if (!properties || !Object.keys(properties).some((key) =>
    guardedWritePathProperties.has(key))) {
    return;
  }
  const hasCatalogPrefix = table.path.length >= 2 &&
    table.path[0]?.toLowerCase() === 'iceberg';
  const namespace = table.path.length === 1
    ? []
    : table.path.slice(hasCatalogPrefix ? 1 : 0, -1);
  return {
    identifier: {
      namespace,
      name: table.path.at(-1) ?? '',
    },
    properties,
  };
}
