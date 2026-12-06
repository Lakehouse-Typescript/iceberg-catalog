export function environmentValue(name) {
  const value = process.env[name];
  if (value === undefined || value.length === 0) {
    throw new Error(`Required environment variable ${name} is not set`);
  }
  return value;
}

export async function applyServiceAuthorization(
  service,
  headers,
  { oauthTimeoutMs } = {},
) {
  const auth = service.auth;
  if (!auth || auth.type === 'none') {
    return headers;
  }
  if (auth.type === 'bearerEnv') {
    return {
      ...headers,
      authorization: `Bearer ${environmentValue(auth.tokenEnv)}`,
    };
  }
  if (auth.type === 'basicEnv') {
    const credentials = `${auth.username}:${environmentValue(auth.passwordEnv)}`;
    return {
      ...headers,
      authorization: `Basic ${Buffer.from(credentials).toString('base64')}`,
    };
  }
  if (auth.type === 'oauthClientCredentials') {
    const tokenUrl = new URL(auth.tokenPath, service.baseUrl);
    const form = new URLSearchParams({
      grant_type: 'client_credentials',
      scope: auth.scope,
    });
    const credentials =
      `${auth.clientId}:${environmentValue(auth.clientSecretEnv)}`;
    const response = await fetch(tokenUrl, {
      method: 'POST',
      headers: {
        authorization: `Basic ${Buffer.from(credentials).toString('base64')}`,
        'content-type': 'application/x-www-form-urlencoded',
      },
      body: form,
      ...(oauthTimeoutMs === undefined
        ? {}
        : { signal: AbortSignal.timeout(oauthTimeoutMs) }),
    });
    if (!response.ok) {
      throw new Error(`OAuth token request failed with ${response.status}`);
    }
    const token = (await response.json()).access_token;
    if (typeof token !== 'string' || token.length === 0) {
      throw new Error('OAuth token response has no access_token');
    }
    return { ...headers, authorization: `Bearer ${token}` };
  }
  throw new Error(`Unsupported auth type: ${auth.type}`);
}
