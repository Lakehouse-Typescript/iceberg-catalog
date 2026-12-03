import { isRecord, isUnknownArray } from './value-utils.js';

const maximumJsonNestingDepth = 128;

export function assertJsonNestingBounded(source: string): void {
  let depth = 0;
  let inString = false;
  let escaped = false;
  for (const character of source) {
    if (inString) {
      if (escaped) {
        escaped = false;
      } else if (character === '\\') {
        escaped = true;
      } else if (character === '"') {
        inString = false;
      }
      continue;
    }
    if (character === '"') {
      inString = true;
    } else if (character === '{' || character === '[') {
      depth += 1;
      if (depth > maximumJsonNestingDepth) {
        throw new SyntaxError(
          `JSON nesting exceeds maximum depth ${maximumJsonNestingDepth}`,
        );
      }
    } else if (character === '}' || character === ']') {
      depth -= 1;
    }
  }
}

function hasUnpairedSurrogate(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (!(next >= 0xdc00 && next <= 0xdfff)) {
        return true;
      }
      index += 1;
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return true;
    }
  }
  return false;
}

export function assertValidJsonStrings(value: unknown): void {
  const pending: unknown[] = [value];
  while (pending.length) {
    const current = pending.pop();
    if (typeof current === 'string') {
      if (hasUnpairedSurrogate(current)) {
        throw new TypeError('JSON strings must contain valid Unicode');
      }
    } else if (isUnknownArray(current)) {
      for (const nested of current) {
        pending.push(nested);
      }
    } else if (isRecord(current)) {
      for (const [key, nested] of Object.entries(current)) {
        if (hasUnpairedSurrogate(key)) {
          throw new TypeError('JSON strings must contain valid Unicode');
        }
        pending.push(nested);
      }
    }
  }
}
