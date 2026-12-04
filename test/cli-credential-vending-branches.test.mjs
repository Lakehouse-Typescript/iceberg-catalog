import assert from 'node:assert/strict';
import test from 'node:test';
import { createCliStorageCredentialVendor } from
  '../dist/catalog/cli-credential-vending.js';

test('rejects each configured S3-compatible endpoint for built-in vending',
  () => {
    const base = {
      ICEBERG_CREDENTIAL_VENDING: 'true',
      ICEBERG_S3_CREDENTIAL_ROLE_ARN:
        'arn:aws:iam::123456789012:role/catalog',
    };
    const warehouse = [{ id: 's3', location: 's3://bucket/warehouse' }];
    for (const setting of [
      { ICEBERG_R2_ACCOUNT_ID: 'account' },
      { ICEBERG_R2_ENDPOINT: 'https://account.r2.cloudflarestorage.com' },
    ]) {
      assert.throws(
        () => createCliStorageCredentialVendor(
          { ...base, ...setting }, warehouse, {},
        ),
        { icebergCode: 'UNSUPPORTED_FEATURE' },
      );
    }
  },
);

test('keeps built-in credential vending disabled when explicitly false', () => {
  const runtime = createCliStorageCredentialVendor({
    ICEBERG_CREDENTIAL_VENDING: 'false',
  }, [], {});

  assert.equal(runtime.vendor, undefined);
});
