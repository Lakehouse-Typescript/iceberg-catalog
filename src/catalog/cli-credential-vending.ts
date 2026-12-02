import { IcebergError } from 'iceberg-typescript';
import {
  createAzureStorageCredentialVendor,
  createGcsStorageCredentialVendor,
  createS3StorageCredentialVendor,
} from 'iceberg-typescript/server';
import type {
  CatalogStorageCredentialVendor,
} from './types.js';
import type {
  CliWarehouse,
  IcebergCatalogCliExtension,
} from './cli-runtime.js';

export function createCliStorageCredentialVendor(
  environment: NodeJS.ProcessEnv,
  warehouses: readonly CliWarehouse[],
  extension: IcebergCatalogCliExtension,
): {
  vendor: CatalogStorageCredentialVendor | undefined;
  close: () => Promise<void>;
} {
  if (extension.loadStorageCredentials) {
    return {
      vendor: extension.loadStorageCredentials,
      close: async () => undefined,
    };
  }
  if (
    !credentialBooleanSetting(environment, 'ICEBERG_CREDENTIAL_VENDING', false)
  ) {
    return { vendor: undefined, close: async () => undefined };
  }
  const providers = new Map<string, CatalogStorageCredentialVendor>();
  const closeMethods: Array<() => void | Promise<void>> = [];
  const schemes = new Set(warehouses.map(({ location }) =>
    /^([a-z][a-z\d+.-]*):/iu.exec(location)?.[1]?.toLowerCase() ?? 'file'
  ));
  if ([...schemes].some((scheme) => ['s3', 's3a', 's3n'].includes(scheme))) {
    const roleArn = environment.ICEBERG_S3_CREDENTIAL_ROLE_ARN;
    if (!roleArn) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'ICEBERG_S3_CREDENTIAL_ROLE_ARN is required for S3 credential vending',
      );
    }
    if (environment.ICEBERG_S3_ENDPOINT || environment.ICEBERG_R2_ACCOUNT_ID ||
      environment.ICEBERG_R2_ENDPOINT) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Built-in S3 credential vending requires AWS S3; use ' +
          'ICEBERG_CONFIG_MODULE for S3-compatible storage',
      );
    }
    const vendor = createS3StorageCredentialVendor({ roleArn });
    providers.set('s3', vendor);
    closeMethods.push(() => vendor.close());
  }
  if (schemes.has('gs')) {
    providers.set('gs', createGcsStorageCredentialVendor());
  }
  if (['abfs', 'abfss', 'wasb', 'wasbs'].some((scheme) =>
    schemes.has(scheme))) {
    providers.set('azure', createAzureStorageCredentialVendor());
  }
  return {
    vendor: async (context) => {
      const location = context.metadata.location;
      const scheme = /^([a-z][a-z\d+.-]*):/iu.exec(location)?.[1]
        ?.toLowerCase();
      const key = credentialProviderKey(scheme);
      const vendor = key ? providers.get(key) : undefined;
      return vendor ? await vendor(context) : [];
    },
    async close() {
      const results = await Promise.allSettled(
        closeMethods.map((close) => close()),
      );
      const failures: unknown[] = [];
      for (const result of results) {
        if (result.status === 'rejected') {
          failures.push(result.reason);
        }
      }
      if (failures.length === 1) {
        throw failures[0];
      }
      if (failures.length > 1) {
        throw new AggregateError(failures, 'Credential vendor cleanup failed');
      }
    },
  };
}

function credentialProviderKey(scheme: string | undefined): string | undefined {
  if (scheme && ['s3', 's3a', 's3n'].includes(scheme)) {
    return 's3';
  }
  if (scheme === 'gs') {
    return 'gs';
  }
  if (scheme && ['abfs', 'abfss', 'wasb', 'wasbs'].includes(scheme)) {
    return 'azure';
  }
}

function credentialBooleanSetting(
  environment: NodeJS.ProcessEnv,
  name: string,
  fallback: boolean,
): boolean {
  const value = environment[name];
  if (value === undefined) {
    return fallback;
  }
  if (value === 'true') {
    return true;
  }
  if (value === 'false') {
    return false;
  }
  throw new IcebergError('INVALID_ARGUMENT', `${name} must be true or false`);
}
