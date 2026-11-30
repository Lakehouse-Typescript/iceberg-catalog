import { timingSafeEqual } from 'node:crypto';
import type { Authenticate } from './types.js';

export function bearerToken(token: string): Authenticate {
  if (!token) {
    throw new TypeError('Bearer token cannot be empty');
  }
  const expected = Buffer.from(token);
  return (request) => {
    const authorization = request.headers.authorization;
    if (typeof authorization !== 'string') {
      return;
    }
    const match = /^Bearer\s+(.+)$/iu.exec(authorization);
    if (!match?.[1]) {
      return;
    }
    const supplied = Buffer.from(match[1]);
    if (
      supplied.byteLength !== expected.byteLength ||
      !timingSafeEqual(supplied, expected)
    ) {
      return;
    }
    return { subject: 'bearer-token' };
  };
}
