import { createRequire } from 'node:module';
import { IcebergError } from 'iceberg-typescript';
import { isRecord } from '../shared/value-utils.js';

const require = createRequire(import.meta.url);

export function gcsAccessTokenProvider(): () => Promise<string> {
  let authClient:
    Promise<{ getAccessToken(): Promise<string | null> }> | undefined;
  return async () => {
    authClient ??= Promise.resolve().then(() => {
      let sdk: unknown;
      try {
        sdk = require('google-auth-library');
      } catch (cause) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'GCS ADC requires the optional google-auth-library package',
          { cause },
        );
      }
      if (!isRecord(sdk) || !isGoogleAuthConstructor(sdk.GoogleAuth)) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE', 'Invalid google-auth-library package',
        );
      }
      const auth = new sdk.GoogleAuth({
        scopes: ['https://www.googleapis.com/auth/cloud-platform'],
      });
      return auth.getClient();
    });
    const token = await (await authClient).getAccessToken();
    if (!token) {
      throw new IcebergError(
        'AUTHENTICATION_FAILED',
        'GCS ADC returned no token',
      );
    }
    return token;
  };
}

export function azureTokenProvider(): (
  location: string,
) => Promise<{ token: string }> {
  let credential: Promise<{
    getToken(scope: string): Promise<{ token: string } | null>;
  }> | undefined;
  return async (_location) => {
    credential ??= Promise.resolve().then(() => {
      let sdk: unknown;
      try {
        sdk = require('@azure/identity');
      } catch (cause) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'Azure managed identity requires the optional ' +
            '@azure/identity package',
          { cause },
        );
      }
      if (
        !isRecord(sdk) ||
        !isAzureCredentialConstructor(sdk.DefaultAzureCredential)
      ) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE', 'Invalid @azure/identity package',
        );
      }
      return new sdk.DefaultAzureCredential();
    });
    const accessToken = await (await credential).getToken(
      'https://storage.azure.com/.default',
    );
    if (!accessToken?.token) {
      throw new IcebergError(
        'AUTHENTICATION_FAILED', 'Azure identity returned no storage token',
      );
    }
    return { token: accessToken.token };
  };
}

function isGoogleAuthConstructor(
  value: unknown,
): value is new (options: { scopes: string[] }) => {
  getClient(): Promise<{ getAccessToken(): Promise<string | null> }>;
} {
  return typeof value === 'function';
}

function isAzureCredentialConstructor(
  value: unknown,
): value is new () => {
  getToken(scope: string): Promise<{ token: string } | null>;
} {
  return typeof value === 'function';
}
