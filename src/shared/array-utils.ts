export function splitIntoChunks<Value>(
  values: readonly Value[],
  maximumSize: number,
): Value[][] {
  const chunks: Value[][] = [];
  for (let index = 0; index < values.length; index += maximumSize) {
    chunks.push(values.slice(index, index + maximumSize));
  }
  return chunks;
}
