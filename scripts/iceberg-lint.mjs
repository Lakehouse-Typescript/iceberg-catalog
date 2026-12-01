function isGlobalError(callee, sourceCode) {
  if (callee.type === 'Identifier') {
    return callee.name === 'Error' && sourceCode.isGlobalReference(callee);
  }
  if (
    callee.type !== 'MemberExpression' || callee.object.type !== 'Identifier' ||
    callee.object.name !== 'globalThis'
  ) {
    return false;
  }
  const { computed, object, property } = callee;
  const name = computed ? property.value : property.name;
  return name === 'Error' && sourceCode.isGlobalReference(object);
}

const noPlainError = {
  create(context) {
    function check(node) {
      if (isGlobalError(node.callee, context.sourceCode)) {
        context.report({
          node,
          message: 'Use IcebergError with an error code.',
        });
      }
    }
    return { CallExpression: check, NewExpression: check };
  },
};

export default {
  meta: { name: 'iceberg' },
  rules: { 'no-plain-error': noPlainError },
};
