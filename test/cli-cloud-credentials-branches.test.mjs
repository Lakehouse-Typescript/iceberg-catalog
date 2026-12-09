import assert from 'node:assert/strict';
import Module from 'node:module';
import test from 'node:test';
import {
  azureTokenProvider,
  gcsAccessTokenProvider,
} from '../dist/catalog/cli-cloud-credentials.js';

async function withMockedRequire(request, result, work) {
  const originalLoad = Module._load;
  Module._load = function (name, ...args) {
    if (name === request) {
      if (result instanceof Error) {
        throw result;
      }
      return result;
    }
    return originalLoad.call(this, name, ...args);
  };
  try {
    await work();
  } finally {
    Module._load = originalLoad;
  }
}

test('caches Google ADC clients and reports invalid or missing credentials',
  async () => {
    let constructions = 0;
    let tokenReads = 0;
    let scopes;
    class GoogleAuth {
      constructor(options) {
        constructions += 1;
        scopes = options.scopes;
      }

      async getClient() {
        return {
          async getAccessToken() {
            tokenReads += 1;
            return 'gcs-token';
          },
        };
      }
    }
    await withMockedRequire('google-auth-library', { GoogleAuth }, async () => {
      const getToken = gcsAccessTokenProvider();
      assert.equal(await getToken(), 'gcs-token');
      assert.equal(await getToken(), 'gcs-token');
    });
    assert.equal(constructions, 1);
    assert.equal(tokenReads, 2);
    assert.deepEqual(scopes, [
      'https://www.googleapis.com/auth/cloud-platform',
    ]);

    await withMockedRequire('google-auth-library', {}, async () => {
      await assert.rejects(gcsAccessTokenProvider()(), {
        icebergCode: 'UNSUPPORTED_FEATURE',
      });
    });
    await withMockedRequire(
      'google-auth-library',
      new Error('package missing'),
      async () => {
        await assert.rejects(gcsAccessTokenProvider()(), {
          icebergCode: 'UNSUPPORTED_FEATURE',
        });
      },
    );
    await withMockedRequire('google-auth-library', {
      GoogleAuth: class {
        async getClient() {
          return { async getAccessToken() { return null; } };
        }
      },
    }, async () => {
      await assert.rejects(gcsAccessTokenProvider()(), {
        icebergCode: 'AUTHENTICATION_FAILED',
      });
    });
  });

test('caches Azure credentials and reports invalid or missing tokens',
  async () => {
    let constructions = 0;
    const requestedScopes = [];
    class DefaultAzureCredential {
      constructor() {
        constructions += 1;
      }

      async getToken(scope) {
        requestedScopes.push(scope);
        return { token: 'azure-token' };
      }
    }
    await withMockedRequire('@azure/identity', {
      DefaultAzureCredential,
    }, async () => {
      const getToken = azureTokenProvider();
      assert.deepEqual(await getToken('abfss://bucket/container'), {
        token: 'azure-token',
      });
      assert.deepEqual(await getToken('abfss://bucket/container'), {
        token: 'azure-token',
      });
    });
    assert.equal(constructions, 1);
    assert.deepEqual(requestedScopes, [
      'https://storage.azure.com/.default',
      'https://storage.azure.com/.default',
    ]);

    await withMockedRequire('@azure/identity', {}, async () => {
      await assert.rejects(azureTokenProvider()('abfss://bucket/container'), {
        icebergCode: 'UNSUPPORTED_FEATURE',
      });
    });
    await withMockedRequire(
      '@azure/identity',
      new Error('package missing'),
      async () => {
        await assert.rejects(
          azureTokenProvider()('abfss://bucket/container'),
          { icebergCode: 'UNSUPPORTED_FEATURE' },
        );
      },
    );
    await withMockedRequire('@azure/identity', {
      DefaultAzureCredential: class {
        async getToken() { return null; }
      },
    }, async () => {
      await assert.rejects(
        azureTokenProvider()('abfss://bucket/container'),
        { icebergCode: 'AUTHENTICATION_FAILED' },
      );
    });
  });
