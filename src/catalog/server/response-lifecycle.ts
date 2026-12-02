import type { ServerResponse } from 'node:http';

export function waitForResponseCompletion(
  response: ServerResponse,
): Promise<void> {
  if (response.writableFinished || response.closed) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const cleanup = () => {
      response.off('finish', complete);
      response.off('close', complete);
    };
    const complete = () => {
      cleanup();
      resolve();
    };
    response.once('finish', complete);
    response.once('close', complete);
    if (response.writableFinished || response.closed) {
      complete();
    }
  });
}
