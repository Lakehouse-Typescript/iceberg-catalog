import type { HttpStreamingResponse } from '../../shared/http-utils.js';

export function waitForResponseCompletion(
  response: HttpStreamingResponse,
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
  });
}
