import { readFileSync } from 'node:fs';
import { relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

const root = fileURLToPath(new URL('../', import.meta.url));
const files = ts.sys.readDirectory(
  root,
  ['.ts', '.tsx', '.mts', '.cts'],
  ['**/node_modules/**', '**/.git/**', 'dist/**'],
);
let failed = false;

function report(message) {
  console.warn(`warning: ${message}`);
}

function fail(message) {
  console.error(message);
  failed = true;
}

const configPath = fileURLToPath(new URL('../tsconfig.json', import.meta.url));
const config = ts.getParsedCommandLineOfConfigFile(
  configPath,
  {},
  {
    ...ts.sys,
    onUnRecoverableConfigFileDiagnostic: (diagnostic) =>
      fail(ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n')),
  },
);
if (!config) {
  process.exit(1);
}
for (const diagnostic of config.errors) {
  fail(ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n'));
}
const program = ts.createProgram(config.fileNames, config.options);
const checker = program.getTypeChecker();
const iteratorTypes = new Map([
  ['AsyncGenerator', 3],
  ['AsyncIterable', 3],
  ['AsyncIterator', 3],
  ['AsyncIterableIterator', 3],
  ['Generator', 3],
  ['Iterable', 3],
  ['Iterator', 3],
  ['IterableIterator', 3],
  ['IteratorResult', 2],
]);
const checkedContainers = new Set([
  ...iteratorTypes.keys(),
  'Array',
  'ReadonlyArray',
  'Promise',
  'PromiseLike',
  'Map',
  'ReadonlyMap',
  'Set',
  'ReadonlySet',
  'AsyncIteratorObject',
  'IteratorObject',
]);

function isUncheckedAny(type) {
  return (
    Boolean(type.flags & ts.TypeFlags.Any) && type.intrinsicName !== 'error'
  );
}

function containsAny(type, seen = new Set()) {
  if (seen.has(type)) {
    return false;
  }
  seen.add(type);
  if (type.flags & ts.TypeFlags.Any) {
    return isUncheckedAny(type);
  }
  if (type.isUnionOrIntersection()) {
    return type.types.some((part) => containsAny(part, seen));
  }
  if (
    type.objectFlags & ts.ObjectFlags.Reference &&
    (checker.isTupleType(type) || checkedContainers.has(type.symbol?.name))
  ) {
    return checker
      .getTypeArguments(type)
      .some((argument) => containsAny(argument, seen));
  }
  return false;
}

for (const path of files.sort()) {
  const name = relative(root, path).replaceAll('\\', '/');
  const checkedSource = program.getSourceFile(path);
  const source =
    checkedSource ??
    ts.createSourceFile(
      name,
      readFileSync(path, 'utf8'),
      ts.ScriptTarget.Latest,
    );

  function location(node) {
    const { line, character } = source.getLineAndCharacterOfPosition(
      node.getStart(source),
    );
    return `${name}:${line + 1}:${character + 1}`;
  }

  function checkAnyTransfer(value, destination) {
    if (!isUncheckedAny(checker.getTypeAtLocation(value))) {
      return;
    }
    const type = destination
      ? checker.getTypeAtLocation(destination)
      : checker.getContextualType(value);
    if (type && !(type.flags & (ts.TypeFlags.Unknown | ts.TypeFlags.Any))) {
      report(
        `${location(
          value)} Narrow any from unknown before using it as a concrete type`,
      );
    }
  }

  function visit(node) {
    if (node.kind === ts.SyntaxKind.AnyKeyword) {
      report(`${location(node)} Explicit any is disallowed`);
    }
    let typeName;
    if (ts.isTypeReferenceNode(node)) {
      typeName = node.typeName;
    } else if (ts.isExpressionWithTypeArguments(node)) {
      typeName = node.expression;
    } else {
      typeName = undefined;
    }
    if (typeName && ts.isIdentifier(typeName)) {
      const arity = iteratorTypes.get(typeName.text);
      if (arity !== undefined && (node.typeArguments?.length ?? 0) < arity) {
        report(`${location(node)} Specify all ${typeName.text} type arguments`);
      }
    }
    if (checkedSource) {
      let target;
      if (
        ts.isPropertyAccessExpression(node) ||
        ts.isElementAccessExpression(node) ||
        ts.isCallExpression(node) ||
        ts.isNewExpression(node)
      ) {
        target = node.expression;
      } else if (ts.isTaggedTemplateExpression(node)) {
        target = node.tag;
      } else {
        target = undefined;
      }
      if (target && isUncheckedAny(checker.getTypeAtLocation(target))) {
        report(`${location(node)} Member access or invocation uses any`);
      }
      if (
        (ts.isSpreadAssignment(node) || ts.isSpreadElement(node)) &&
        containsAny(checker.getTypeAtLocation(node.expression))
      ) {
        report(`${location(node)} Spread contains any`);
      }
      let propertyValue;
      if (ts.isPropertyAssignment(node)) {
        propertyValue = node.initializer;
      } else if (ts.isShorthandPropertyAssignment(node)) {
        propertyValue = node.name;
      } else {
        propertyValue = undefined;
      }
      if (
        propertyValue &&
        containsAny(checker.getTypeAtLocation(propertyValue))
      ) {
        report(`${location(propertyValue)} Property value contains any`);
      }
      if (
        (ts.isVariableDeclaration(node) ||
          ts.isParameter(node) ||
          ts.isPropertyDeclaration(node)) &&
        node.initializer
      ) {
        checkAnyTransfer(node.initializer, node.name);
      }
      if (
        ts.isBinaryExpression(node) &&
        node.operatorToken.kind === ts.SyntaxKind.EqualsToken
      ) {
        checkAnyTransfer(node.right, node.left);
      }
      if (ts.isReturnStatement(node) && node.expression) {
        checkAnyTransfer(node.expression);
      }
      if (ts.isArrowFunction(node) && !ts.isBlock(node.body)) {
        checkAnyTransfer(node.body);
      }
      if (ts.isCallExpression(node) || ts.isNewExpression(node)) {
        for (const argument of node.arguments ?? []) {
          checkAnyTransfer(argument);
        }
      }
      if (
        (ts.isVariableDeclaration(node) ||
          ts.isBindingElement(node) ||
          ts.isParameter(node) ||
          ts.isPropertyDeclaration(node)) &&
        ts.isIdentifier(node.name) &&
        containsAny(checker.getTypeAtLocation(node.name))
      ) {
        report(`${location(node.name)} Binding contains any`);
      }
      if (ts.isFunctionLike(node) && node.body) {
        const signature = checker.getSignatureFromDeclaration(node);
        if (
          signature &&
          containsAny(checker.getReturnTypeOfSignature(signature))
        ) {
          report(
            `${location(node.name ?? node)} Function return type contains any`,
          );
        }
      }
    }
    if (ts.isAsExpression(node) || ts.isTypeAssertionExpression(node)) {
      report(`${location(node)} Type assertions are disallowed`);
    }
    if (ts.isNonNullExpression(node)) {
      report(`${location(node)} Non-null assertions are disallowed`);
    }
    if (
      (ts.isPropertyDeclaration(node) || ts.isVariableDeclaration(node)) &&
      node.exclamationToken
    ) {
      report(
        `${location(node.exclamationToken)
          } Definite assignment assertions are disallowed`,
      );
    }
    ts.forEachChild(node, visit);
  }

  visit(source);
}

if (!failed && process.argv.includes('--build')) {
  const result = program.emit();
  if (result.emitSkipped) {
    fail(ts.formatDiagnostics(result.diagnostics, {
      getCanonicalFileName: (path) => path,
      getCurrentDirectory: () => root,
      getNewLine: () => '\n',
    }));
  }
}

if (failed) {
  process.exitCode = 1;
}
