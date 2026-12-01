import { execFileSync } from 'node:child_process';
import { lstatSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const maximumLength = 80;
const root = fileURLToPath(new URL('../', import.meta.url));
const decoder = new TextDecoder('utf-8', { fatal: true });
const files = execFileSync('git', [
  'ls-files', '--cached', '--others', '--exclude-standard', '-z', '--',
  'src', 'test', 'scripts',
], { cwd: root, encoding: 'utf8' })
  .split('\0')
  .filter(Boolean)
  .sort();

function readText(name) {
  const path = join(root, name);
  const info = lstatSync(path, { throwIfNoEntry: false });
  if (!info?.isFile()) {
    return;
  }
  const bytes = readFileSync(path);
  if (bytes.includes(0)) {
    return;
  }
  try {
    return decoder.decode(bytes);
  } catch (error) {
    if (!(error instanceof TypeError)) {
      throw error;
    }
  }
}

function testTitles(name, text) {
  const spans = new Map();
  if (!/^(?:test|interop)\/.*\.[cm]?[jt]s$/u.test(name)) {
    return spans;
  }
  const source = ts.createSourceFile(
    name,
    text,
    ts.ScriptTarget.Latest,
    true,
  );
  const runner =
    /^(?:test|it|describe|suite|t\.test)(?:\.(?:skip|todo|only))?$/u;
  function visit(node) {
    if (
      ts.isCallExpression(node) &&
      runner.test(node.expression.getText(source))
    ) {
      const [title] = node.arguments;
      if (title && ts.isStringLiteralLike(title)) {
        const start = source.getLineAndCharacterOfPosition(title.getStart());
        const end = source.getLineAndCharacterOfPosition(title.getEnd());
        if (start.line === end.line) {
          const titles = spans.get(start.line) ?? [];
          titles.push([start.character + 1, end.character - 1]);
          spans.set(start.line, titles);
        }
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(source);
  return spans;
}

function withoutTitles(line, titles = []) {
  for (const [start, end] of titles.toReversed()) {
    line = line.slice(0, start) + line.slice(end);
  }
  return line;
}

for (const name of files) {
  const text = readText(name);
  if (text === undefined) {
    continue;
  }
  const lines = text.split(/\r?\n/u);
  let titles;
  for (const [index, line] of lines.entries()) {
    if (Array.from(line).length <= maximumLength) {
      continue;
    }
    titles ??= testTitles(name, text);
    if (
      Array.from(withoutTitles(line, titles.get(index))).length <= maximumLength
    ) {
      continue;
    }
    console.error(
      `${name}:${index + 1}: ${Array.from(line).length} characters ` +
        `(maximum ${maximumLength})`,
    );
    process.exitCode = 1;
  }
}
