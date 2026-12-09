import assert from 'node:assert/strict';
import test from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import { HttpError } from '../dist/shared/http-utils.js';
import {
  registerWithReservationRecovery,
} from '../dist/catalog/rest/registration-location-reservation.js';

const identifier = { namespace: ['analytics'], name: 'events' };
const metadata = {
  location: 'file:///warehouse/analytics/events',
  'table-uuid': 'table-uuid',
};
const metadataLocation =
  'file:///warehouse/analytics/events/metadata/v1.metadata.json';
const registeredTable = { metadata, metadataLocation };
const conflict = () => new IcebergError(
  'CATALOG_ALREADY_EXISTS',
  'Table locations must not overlap',
);

function registrationContext(overrides = {}) {
  const catalog = {
    warehouse: '/warehouse',
    async registerTable(_id, location, options) {
      await options.validate(metadata, location);
      return registeredTable;
    },
    async loadTable() {
      throw new IcebergError('CATALOG_NOT_FOUND', 'table not found');
    },
    ...overrides,
  };
  return {
    options: { catalog },
    signal: new AbortController().signal,
    async validateTable() {},
    async authorize() {},
  };
}

test('registers recovered tables directly without reservation recovery', async () => {
  const authorization = [];
  const context = registrationContext({
    async registerTable(_id, location, options) {
      await options.authorizeRecovery({ namespace: ['sales'] });
      await options.validate(metadata, location);
      return registeredTable;
    },
  });
  context.authorize = async (...args) => authorization.push(args);
  assert.equal(
    await registerWithReservationRecovery(
      context,
      identifier,
      metadata,
      metadataLocation,
      false,
      true,
    ),
    registeredTable,
  );
  assert.deepEqual(authorization, [
    ['read', { kind: 'namespace', namespace: ['sales'] }],
    ['write', { kind: 'namespace', namespace: ['sales'] }],
  ]);
});

test('keeps registration conflicts when a reservation differs or a table exists', async () => {
  const differentReservation = registrationContext({
    async registerTable() {
      throw conflict();
    },
    async loadStagedTableMetadata() {
      return { ...metadata, 'table-uuid': 'another-table' };
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      differentReservation,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    { icebergCode: 'CATALOG_ALREADY_EXISTS' },
  );

  const alreadyRegistered = registrationContext({
    async registerTable() {
      throw conflict();
    },
    async loadStagedTableMetadata() {
      return metadata;
    },
    async loadTable() {
      return registeredTable;
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      alreadyRegistered,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    { icebergCode: 'CATALOG_ALREADY_EXISTS' },
  );
});

test('requires reservation support before releasing a staged location', async () => {
  const context = registrationContext({
    async registerTable() {
      throw conflict();
    },
    async loadStagedTableMetadata() {
      return metadata;
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      context,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    (error) => error instanceof HttpError && error.status === 501,
  );
});

test('accepts recognized missing table responses during reservation checks', async () => {
  for (const missing of [
    new IcebergError('FILE_NOT_FOUND', 'missing table'),
    new HttpError(404, 'missing table'),
  ]) {
    let registrations = 0;
    const context = registrationContext({
      async registerTable() {
        registrations += 1;
        if (registrations === 1) {
          throw new IcebergError(
            'CATALOG_ALREADY_EXISTS',
            'A staged table creation is already active',
          );
        }
        return registeredTable;
      },
      async loadStagedTableMetadata() {
        return metadata;
      },
      async releaseTableLocationReservation() {},
      async reserveTableLocation() {},
      async loadTable() {
        throw missing;
      },
    });
    assert.equal(
      await registerWithReservationRecovery(
        context,
        identifier,
        metadata,
        metadataLocation,
        false,
        false,
      ),
      registeredTable,
    );
  }
});

test('propagates unexpected lookup failures while checking existing tables', async () => {
  const lookupFailure = new Error('catalog lookup failed');
  const context = registrationContext({
    async registerTable() {
      throw conflict();
    },
    async loadStagedTableMetadata() {
      return metadata;
    },
    async loadTable() {
      throw lookupFailure;
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      context,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    (error) => error === lookupFailure,
  );
});

test('preserves unrelated failures and avoids restoring an unchanged reservation', async () => {
  const unrelatedFailure = new Error('permission denied');
  const directFailure = registrationContext({
    async registerTable() {
      throw unrelatedFailure;
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      directFailure,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    (error) => error === unrelatedFailure,
  );

  let attempts = 0;
  const retryFailure = new Error('retry failed');
  const unchangedReservation = registrationContext({
    async registerTable() {
      attempts += 1;
      if (attempts === 1) {
        throw conflict();
      }
      throw retryFailure;
    },
    async loadStagedTableMetadata() {
      return metadata;
    },
    async releaseTableLocationReservation() {},
    async reserveTableLocation() {
      assert.fail('unchanged reservations must not be rewritten');
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      unchangedReservation,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    (error) => error === retryFailure,
  );
});

test('validates recovery locations and maps corrupt client metadata', async () => {
  const changedLocation = registrationContext({
    async registerTable(_id, location, options) {
      await options.validate({
        ...metadata,
        location: 'file:///warehouse/analytics/changed',
      }, location);
      return registeredTable;
    },
  });
  await assert.rejects(
    registerWithReservationRecovery(
      changedLocation,
      identifier,
      metadata,
      metadataLocation,
      false,
      true,
    ),
    (error) => error instanceof HttpError && error.status === 409,
  );

  const corruptMetadata = registrationContext();
  corruptMetadata.validateTable = async () => {
    throw new IcebergError('INVALID_METADATA', 'invalid metadata');
  };
  await assert.rejects(
    registerWithReservationRecovery(
      corruptMetadata,
      identifier,
      metadata,
      metadataLocation,
      false,
      true,
    ),
    (error) => error instanceof HttpError && error.status === 400 &&
      error.errorType === 'BadRequestException',
  );
});

test('restores a reservation after a failed retry and returns a matching table race', async () => {
  let reservation = metadata;
  let registrations = 0;
  let restored;
  let tableAppearsAfterRetry = true;
  const retryContext = registrationContext({
    async registerTable(_id, location, options) {
      registrations += 1;
      if (registrations === 1) {
        throw conflict();
      }
      await options.validate(metadata, location);
      throw new Error('registration lost a race');
    },
    async loadStagedTableMetadata() {
      return reservation;
    },
    async releaseTableLocationReservation() {
      reservation = undefined;
    },
    async reserveTableLocation(_id, value) {
      restored = value;
      reservation = value;
    },
    async loadTable() {
      if (registrations > 1 && tableAppearsAfterRetry) {
        return registeredTable;
      }
      throw new IcebergError('CATALOG_NOT_FOUND', 'table not found');
    },
  });

  assert.equal(
    await registerWithReservationRecovery(
      retryContext,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    registeredTable,
  );
  assert.equal(restored, undefined);

  reservation = metadata;
  registrations = 0;
  tableAppearsAfterRetry = false;
  retryContext.options.catalog.reserveTableLocation = async (_id, value) => {
    restored = value;
    throw new Error('reservation restoration failed');
  };
  await assert.rejects(
    registerWithReservationRecovery(
      retryContext,
      identifier,
      metadata,
      metadataLocation,
      false,
      false,
    ),
    (error) => error instanceof AggregateError &&
      error.errors[0]?.message === 'registration lost a race' &&
      error.errors[1]?.message === 'reservation restoration failed',
  );
});
