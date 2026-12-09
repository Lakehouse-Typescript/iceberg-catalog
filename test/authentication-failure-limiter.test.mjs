import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AuthenticationFailureLimiter,
  authenticationCredential,
} from '../dist/catalog/server/authentication-failure-limiter.js';

function request(remoteAddress, authorization) {
  return {
    socket: { remoteAddress },
    headers: { authorization },
  };
}

test('limits repeated authentication failures per client and credential', () => {
  const limiter = new AuthenticationFailureLimiter();
  const client = request('192.0.2.1', 'Bearer rejected');
  const now = 10_000;

  assert.equal(
    limiter.retryAfterSeconds(client, 'Bearer rejected', now), undefined,
  );
  for (let attempt = 0; attempt < 9; attempt += 1) {
    limiter.recordAttempt(client, 'Bearer rejected', now + attempt, true);
  }
  assert.equal(
    limiter.retryAfterSeconds(client, 'Bearer rejected', now + 9),
    undefined,
  );
  limiter.recordAttempt(client, 'Bearer rejected', now + 9, true);
  assert.equal(
    limiter.retryAfterSeconds(client, 'Bearer rejected', now + 9),
    60,
  );
  assert.equal(
    limiter.retryAfterSeconds(client, 'Bearer other', now + 9),
    undefined,
  );
  assert.equal(
    limiter.retryAfterSeconds(client, 'Bearer rejected', now + 60_010),
    undefined,
  );
});

test('ignores successful attempts and requests without a client address', () => {
  const limiter = new AuthenticationFailureLimiter();
  const client = request('192.0.2.2', 'Bearer rejected');
  const addressless = request(undefined, 'Bearer rejected');

  limiter.recordAttempt(client, 'Bearer rejected', 1, false);
  limiter.recordAttempt(addressless, 'Bearer rejected', 1, true);
  assert.equal(
    limiter.retryAfterSeconds(client, 'Bearer rejected', 1), undefined,
  );
  assert.equal(
    limiter.retryAfterSeconds(addressless, 'Bearer rejected', 1),
    undefined,
  );
});

test('evicts the oldest client when the tracking limit is reached', () => {
  const limiter = new AuthenticationFailureLimiter();
  for (let index = 0; index <= 4_096; index += 1) {
    const client = request(`192.0.2.${index}`, 'Bearer rejected');
    limiter.recordAttempt(client, 'Bearer rejected', index, true);
  }

  assert.equal(
    limiter.retryAfterSeconds(
      request('192.0.2.0', 'Bearer rejected'), 'Bearer rejected', 5_000,
    ),
    undefined,
  );
  assert.equal(
    limiter.retryAfterSeconds(
      request('192.0.2.4096', 'Bearer rejected'), 'Bearer rejected', 5_000,
    ),
    undefined,
  );
});

test('extracts string and combined authorization credentials', () => {
  assert.equal(authenticationCredential(request('192.0.2.3', 'Bearer token')),
    'Bearer token');
  assert.equal(
    authenticationCredential(request('192.0.2.3', ['Basic a', 'Bearer b'])),
    'Basic a, Bearer b',
  );
  assert.equal(authenticationCredential(request('192.0.2.3', '')), undefined);
  assert.equal(
    authenticationCredential(request('192.0.2.3', undefined)), undefined,
  );
});
