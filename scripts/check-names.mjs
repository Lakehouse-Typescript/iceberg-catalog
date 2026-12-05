import { relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const root = fileURLToPath(new URL('../', import.meta.url));
const extensions = ['.ts', '.mts', '.cts', '.js', '.mjs', '.cjs'];
const files = ts.sys.readDirectory(
  root,
  extensions,
  ['**/node_modules/**', '**/target/**'],
  ['src/**/*', 'test/**/*', 'scripts/**/*'],
);
const kebabCase = /^[a-z0-9]+(?:-[a-z0-9]+)*$/u;
const camelCase = /^[a-z][a-zA-Z0-9]*$/u;
const pascalCase = /^[A-Z][a-zA-Z0-9]*$/u;
const upperSnakeCase = /^[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*$/u;
const unusedBinding = /^_(?:[a-z][a-zA-Z0-9]*)?$/u;
const acronymCase = /[a-z0-9](?:ID|UUID|URL)(?:[A-Z]|$)|Io(?:[A-Z]|$)/u;
const nodeStreamLifecycleMethods = new Set([
  '_destroy',
  '_final',
  '_read',
  '_write',
]);

function report(message) {
  console.error(message);
  process.exitCode = 1;
}

function checkFileName(name) {
  const segments = name.split('/');
  const basename = segments.pop();
  if (
    segments.some((segment) => !kebabCase.test(segment)) ||
    basename.split('.').some((segment) => !kebabCase.test(segment))
  ) {
    report(`${name}: use kebab-case for files and directories`);
  }
}

function checkName(source, name, patterns, style) {
  if (!name || !(ts.isIdentifier(name) || ts.isPrivateIdentifier(name))) {
    return;
  }
  const value = name.text.replace(/^#/u, '');
  if (
    patterns.some((pattern) => pattern.test(value)) &&
    (upperSnakeCase.test(value) || !acronymCase.test(value))
  ) {
    return;
  }
  const { line, character } = source.getLineAndCharacterOfPosition(
    name.getStart(source),
  );
  const location = `${source.fileName}:${line + 1}:${character + 1}`;
  report(`${location}: ${value} uses ${style}`);
}

function checkBinding(source, name, constant = false) {
  if (ts.isArrayBindingPattern(name) || ts.isObjectBindingPattern(name)) {
    for (const element of name.elements) {
      if (ts.isBindingElement(element)) {
        checkBinding(source, element.name, constant);
      }
    }
    return;
  }
  const patterns = [camelCase, unusedBinding];
  if (constant) {
    patterns.push(upperSnakeCase);
  }
  if (ts.isBindingElement(name.parent)) {
    patterns.push(pascalCase);
  }
  checkName(source, name, patterns, 'a nonstandard binding name');
}

function checkDeclaration(source, node) {
  if (ts.isVariableDeclaration(node)) {
    checkBinding(
      source, node.name, Boolean(node.parent.flags & ts.NodeFlags.Const),
    );
  } else if (ts.isParameter(node)) {
    checkBinding(source, node.name);
  } else if (
    ts.isClassLike(node) || ts.isInterfaceDeclaration(node) ||
    ts.isTypeAliasDeclaration(node) || ts.isTypeParameterDeclaration(node) ||
    ts.isEnumDeclaration(node)
  ) {
    checkName(source, node.name, [pascalCase], 'a nonstandard type name');
  } else if (
    ts.isFunctionDeclaration(node) || ts.isFunctionExpression(node) ||
    (ts.isClassLike(node.parent) &&
      (ts.isMethodDeclaration(node) || ts.isAccessor(node)))
  ) {
    if (
      ts.isMethodDeclaration(node) &&
      ts.hasSyntacticModifier(node, ts.ModifierFlags.Override) &&
      ts.isIdentifier(node.name) &&
      nodeStreamLifecycleMethods.has(node.name.text)
    ) {
      return;
    }
    checkName(source, node.name, [camelCase], 'a nonstandard function name');
  } else if (ts.isPropertyDeclaration(node)) {
    const patterns = ts.hasSyntacticModifier(node, ts.ModifierFlags.Readonly)
      ? [camelCase, upperSnakeCase]
      : [camelCase];
    checkName(source, node.name, patterns, 'a nonstandard class field name');
  }
}

for (const file of files.sort()) {
  const name = relative(root, file).replaceAll('\\', '/');
  checkFileName(name);
  const source = ts.createSourceFile(
    name, ts.sys.readFile(file), ts.ScriptTarget.Latest, true,
  );
  const visit = (node) => {
    checkDeclaration(source, node);
    ts.forEachChild(node, visit);
  };
  ts.forEachChild(source, visit);
}
