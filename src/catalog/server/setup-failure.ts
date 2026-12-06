export async function failSetupAfterCleanup(
  error: unknown,
  cleanups: readonly (() => void | Promise<void>)[],
  message: string,
): Promise<never> {
  const failures: unknown[] = [error];
  for (const cleanup of cleanups) {
    try {
      await cleanup();
    } catch (cleanupError) {
      failures.push(cleanupError);
    }
  }
  if (failures.length > 1) {
    throw new AggregateError(failures, message);
  }
  throw error;
}
