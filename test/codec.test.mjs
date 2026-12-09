import assert from 'node:assert/strict';
import test from 'node:test';
import { IcebergError } from 'iceberg-typescript';
import {
  decodeSqlParameters,
  decodeSqlValue,
  encodeSqlValue,
} from '../dist/catalog/sql/codec.js';
import { sqlRecordValue } from '../dist/catalog/sql/codec-records.js';
import { HttpError } from '../dist/shared/http-utils.js';
import {
  sendSqlError,
  sqlErrorCode,
  sqlErrorMessage,
  sqlErrorType,
  sqlStatus,
} from '../dist/catalog/sql/errors.js';

test('round-trips tagged SQL values, maps, and nested containers', () => {
  for (const value of [
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ]) {
    const encoded = encodeSqlValue(value);
    const decoded = decodeSqlValue(encoded);
    if (Number.isNaN(value)) {
      assert.equal(Number.isNaN(decoded), true);
    } else {
      assert.equal(decoded, value);
    }
  }

  const map = new Map([
    ['one', 1n],
    ['two', Number.NaN],
  ]);
  const encoded = encodeSqlValue(map);
  assert.equal(encoded.$type, 'map');
  const decoded = decodeSqlValue(encoded);
  assert.equal(decoded instanceof Map, true);
  assert.equal(decoded.get('one'), 1n);
  assert.equal(Number.isNaN(decoded.get('two')), true);
  const binaryBytes = Uint8Array.from([1, 2, 255]);
  const values = [
    { kind: 'date', day: 1 },
    { kind: 'decimal', coefficient: 12345n, scale: 2 },
    { kind: 'time', microseconds: 123n },
    { kind: 'binary', bytes: binaryBytes },
    {
      kind: 'timestamp',
      epochNanoseconds: 123456789n,
      withTimeZone: false,
    },
  ];

  for (const value of values) {
    const decoded = decodeSqlValue(encodeSqlValue(value));
    assert.equal(decoded.kind, value.kind);
  }
  const decodedBinary = decodeSqlValue(encodeSqlValue({
    kind: 'binary',
    bytes: binaryBytes,
  }));
  assert.equal(
    Buffer.from(decodedBinary.bytes).equals(Buffer.from(binaryBytes)),
    true,
  );
  const decodedTimestamp = decodeSqlValue(encodeSqlValue(values[4]));
  assert.equal(decodedTimestamp.epochNanoseconds, 123456789n);
  assert.equal(decodedTimestamp.withTimeZone, false);

  assert.deepEqual(decodeSqlValue(encodeSqlValue({
    kind: 'struct',
    fields: { count: 2n, nested: [false, { name: 'events' }] },
  })), {
    kind: 'struct',
    fields: { count: 2n, nested: [false, { name: 'events' }] },
  });
  assert.deepEqual(decodeSqlValue({
    $type: 'record',
    entries: [
      ['name', 'events'],
      ['count', { $type: 'bigint', value: '2' }],
    ],
  }), { name: 'events', count: 2n });
  assert.deepEqual(decodeSqlValue(encodeSqlValue([
    new Date('2024-02-03T04:05:06.000Z'),
    Uint8Array.from([3, 4]),
    -0,
  ])).map((value) => value.kind ?? value), [
    'timestamp',
    'binary',
    -0,
  ]);
  assert.equal(encodeSqlValue(3.5), 3.5);
  assert.deepEqual(decodeSqlParameters([{
    $type: 'map',
    entries: [['value', 1]],
  }]), [{
    kind: 'map',
    entries: [['value', 1]],
  }]);

  const extraFieldDate = {
    kind: 'date',
    day: 1,
    note: 'kept as an ordinary record',
  };
  assert.deepEqual(encodeSqlValue(extraFieldDate), {
    kind: 'date',
    day: 1,
    note: 'kept as an ordinary record',
  });
});

test('round-trips timezone-aware SQL timestamps as UTC wall-clock values', () => {
  const value = {
    kind: 'timestamp',
    epochNanoseconds: 1_700_000_000_123_456_789n,
    withTimeZone: true,
  };
  const encoded = encodeSqlValue({ ...value, formatZone: true });
  assert.equal(encoded.withTimeZone, true);
  assert.doesNotMatch(encoded.value, /Z$/u);

  const [decoded] = decodeSqlParameters([encoded]);
  assert.equal(decoded.kind, 'timestamp');
  assert.equal(decoded.withTimeZone, true);
  assert.equal(decoded.epochNanoseconds, value.epochNanoseconds);
});

test('decodes offset timestamps with the formatting marker', () => {
  for (const value of [
    '1970-01-01T02:00:00+02:00',
    '1970-01-01T00:00:00+00:00',
  ]) {
    const [decoded] = decodeSqlParameters([{
      $type: 'timestamp', value, withTimeZone: true, formatZone: true,
    }]);
    assert.equal(decoded.kind, 'timestamp');
    assert.equal(decoded.withTimeZone, true);
    assert.equal(decoded.epochNanoseconds, 0n);
  }
});

test('decodes expanded Gregorian dates and rejects duplicate map keys', () => {
  assert.deepEqual(decodeSqlValue({
    $type: 'date',
    value: '+010000-01-01',
  }), { kind: 'date', day: 2_932_897 });
  assert.deepEqual(decodeSqlValue({
    $type: 'date',
    value: '-000001-12-31',
  }), { kind: 'date', day: -719_529 });
  assert.deepEqual(decodeSqlValue({
    $type: 'date',
    value: '+010000-02-29',
  }), { kind: 'date', day: 2_932_956 });

  for (const value of [
    '+009999-01-01',
    '-000000-01-01',
    '+010000-13-01',
    '+010000-02-30',
    '+999999999999999-01-01',
  ]) {
    assert.throws(
      () => decodeSqlValue({ $type: 'date', value }),
      { status: 400 },
    );
  }

  assert.throws(() => decodeSqlValue({
    $type: 'map',
    entries: [[1, 'first'], [1, 'second']],
  }), { status: 400, message: 'Duplicate map key in SQL parameter' });
});

test('encodes structured SQL values and preserves unmatched record shapes', () => {
  const decimalValue = encodeSqlValue({
    kind: 'decimal',
    coefficient: 123n,
    scale: 2,
  });
  assert.equal(decimalValue.$type, 'decimal');
  assert.equal(typeof decimalValue.value, 'string');
  assert.throws(() => encodeSqlValue({
    kind: 'decimal',
    coefficient: '123',
    scale: 2,
  }), /decimal scale/u);
  for (const scale of [1.5, -1, 39]) {
    assert.throws(() => encodeSqlValue({
      kind: 'decimal',
      coefficient: 123n,
      scale,
    }), /decimal scale/u);
  }

  for (const value of [
    { kind: 'decimal', coefficient: 123n, scale: 2, source: 'record' },
    { kind: 'struct', fields: [], source: 'record' },
    { kind: 'date', day: '1' },
    { kind: 'date', day: 1, source: 'record' },
    { kind: 'time', microseconds: 1 },
    { kind: 'time', microseconds: 1n, source: 'record' },
    { kind: 'binary', bytes: [1, 2] },
    { kind: 'binary', bytes: Uint8Array.of(1), source: 'record' },
    { kind: 'timestamp', epochNanoseconds: '1', withTimeZone: true },
    {
      kind: 'timestamp',
      epochNanoseconds: 1n,
      withTimeZone: 'true',
    },
    {
      kind: 'timestamp',
      epochNanoseconds: 1n,
      withTimeZone: true,
      source: 'record',
    },
  ]) {
    const encoded = encodeSqlValue(value);
    assert.equal(Object.hasOwn(encoded, '$type'), false, value.kind);
    assert.equal(encoded.kind, value.kind);
  }

  assert.deepEqual(encodeSqlValue({ $type: 'domain-value', value: 1 }), {
    $type: 'record',
    entries: [['$type', 'domain-value'], ['value', 1]],
  });
  assert.equal(encodeSqlValue(null), null);
  assert.equal(encodeSqlValue(undefined), undefined);
  assert.equal(encodeSqlValue(true), true);
});

test('rejects malformed tagged and record SQL parameters', () => {
  for (const value of [
    { $type: 'map', entries: [['only one value']] },
    { $type: 'map', entries: [], extra: true },
    { $type: 'record', entries: [['only one value']] },
    { $type: 'record', entries: [[1, 'events']] },
    { $type: 'record', entries: [], extra: true },
    { $type: 'double', value: 'not-a-double' },
    { $type: 'future-value', value: 1 },
    { $type: 1, value: 1 },
    { $type: 'binary', base64: 1 },
    { $type: 'binary', base64: '@@==' },
    { $type: 'bigint', value: '01' },
    { $type: 'bigint', value: '1', extra: true },
    { $type: 'bigint', value: '9223372036854775808' },
    { $type: 'bigint', value: '-9223372036854775809' },
    { $type: 'date', value: 1 },
    { $type: 'date', value: 'not-a-date' },
    { $type: 'date', value: '1970-01-01', extra: true },
    { $type: 'decimal', value: 1 },
    { $type: 'decimal', value: 'not-a-decimal' },
    { $type: 'decimal', value: '1', extra: true },
    { $type: 'time', microseconds: '01' },
    { $type: 'time', microseconds: '86400000001' },
    { $type: 'double', value: 'NaN', extra: true },
    {
      $type: 'timestamp',
      value: '1970-01-01T00:00:00.000Z',
      withTimeZone: 1,
    },
    {
      $type: 'timestamp',
      value: '1970-01-01T00:00:00Z',
      withTimeZone: true,
      extra: true,
    },
  ]) {
    assert.throws(() => decodeSqlValue(value), { status: 400 });
  }

  let deeplyNested = 'value';
  for (let depth = 0; depth < 66; depth += 1) {
    deeplyNested = [deeplyNested];
  }
  assert.throws(() => decodeSqlValue(deeplyNested), { status: 400 });
  assert.throws(() => decodeSqlParameters([Symbol('unsupported')]), {
    status: 400,
  });
  let deeplyNestedMap = 'value';
  for (let depth = 0; depth < 66; depth += 1) {
    deeplyNestedMap = {
      $type: 'map',
      entries: [['nested', deeplyNestedMap]],
    };
  }
  assert.throws(() => decodeSqlParameters([deeplyNestedMap]), {
    status: 400,
  });

  for (const parameter of [
    { kind: 'variant', metadata: [1], value: [2] },
    { kind: 'variant', metadata: 'AA==', value: 'AQ==' },
    { kind: 'interval', type: 'interval day', value: 3n },
    {
      kind: 'file',
      uri: 'file:///tmp/data.parquet',
      offset: null,
      size: null,
      content_type: null,
      checksum: null,
      inline: null,
    },
  ]) {
    assert.throws(
      () => decodeSqlParameters([parameter]),
      { status: 400 },
    );
  }
});

test('bounds decimal scales in both SQL parameter formats', () => {
  assert.equal(
    decodeSqlParameters([{
      kind: 'decimal',
      coefficient: 0n,
      scale: 0,
    }])[0].coefficient,
    0n,
  );
  assert.equal(decodeSqlValue({ $type: 'decimal', value: '0.000' }).coefficient,
    0n);
  assert.equal(
    decodeSqlParameters([{
      kind: 'decimal',
      coefficient: 12n,
      scale: 1,
    }])[0].coefficient,
    12n,
  );
  assert.equal(
    decodeSqlParameters([{
      kind: 'decimal',
      coefficient: '1',
      scale: 38,
    }])[0].scale,
    38,
  );
  assert.throws(
    () => decodeSqlParameters([{
      kind: 'decimal',
      coefficient: '1',
      scale: 100_000_000,
    }]),
    { status: 400 },
  );
  assert.throws(
    () => decodeSqlValue({ $type: 'decimal', value: '1e-1000' }),
    { status: 400 },
  );
  assert.throws(
    () => decodeSqlValue({
      $type: 'decimal',
      value: '9'.repeat(39),
    }),
    { status: 400 },
  );
  assert.throws(
    () => decodeSqlParameters([{
      kind: 'decimal',
      coefficient: BigInt('9'.repeat(39)),
      scale: 0,
    }]),
    { status: 400 },
  );
  assert.throws(
    () => encodeSqlValue({
      kind: 'decimal',
      coefficient: 1n,
      scale: 100_000_000,
    }),
    /outside the supported range/u,
  );
});

test('covers legacy SQL record variants and struct fallbacks', () => {
  const convert = (value) => value;
  const convertDecimal = (coefficient, scale) => ({
    kind: 'decimal',
    coefficient,
    scale,
  });
  const recordValue = (record) =>
    sqlRecordValue(record, 0, convert, convertDecimal);

  assert.deepEqual(recordValue({ kind: 'date', day: -2 }), {
    kind: 'date', day: -2,
  });
  assert.deepEqual(recordValue({ kind: 'date', day: '2' }), {
    kind: 'struct', fields: { kind: 'date', day: '2' },
  });
  assert.throws(() => recordValue({ kind: 'date', day: 100_000_001 }), {
    status: 400,
  });

  assert.deepEqual(
    recordValue({ kind: 'decimal', coefficient: '-120', scale: 2 }),
    { kind: 'decimal', coefficient: -120n, scale: 2 },
  );
  for (const decimal of [
    { coefficient: '1.2', scale: 1 },
    { coefficient: '9'.repeat(39), scale: 0 },
    { coefficient: '1', scale: 100_000_000 },
  ]) {
    assert.throws(() => recordValue({ kind: 'decimal', ...decimal }), {
      status: 400,
    });
  }
  assert.throws(
    () => sqlRecordValue(
      { kind: 'decimal', coefficient: '1', scale: 0 },
      0,
      convert,
      () => { throw new Error('decimal conversion failed'); },
    ),
    { status: 400 },
  );

  assert.deepEqual(recordValue({ kind: 'time', microseconds: '12' }), {
    kind: 'time', microseconds: 12n,
  });
  assert.deepEqual(recordValue({ kind: 'time', microseconds: 'nope' }), {
    kind: 'struct', fields: { kind: 'time', microseconds: 'nope' },
  });
  assert.throws(() => recordValue({ kind: 'time', microseconds: -1n }), {
    status: 400,
  });

  const bytes = Uint8Array.of(1, 2);
  assert.deepEqual(recordValue({ kind: 'binary', bytes }), {
    kind: 'binary', bytes,
  });
  assert.deepEqual(recordValue({ kind: 'binary', bytes: [1, 2] }), {
    kind: 'struct', fields: { kind: 'binary', bytes: [1, 2] },
  });
  assert.deepEqual(recordValue({
    kind: 'variant', metadata: bytes, value: bytes,
  }), { kind: 'variant', metadata: bytes, value: bytes });
  assert.throws(() => recordValue({
    kind: 'variant', metadata: 'AA==', value: 'AQ==',
  }), { status: 400 });
  for (const kind of ['interval', 'file']) {
    const record = kind === 'interval'
      ? { kind, type: 'interval day', value: 3n }
      : {
        kind,
        uri: 'file:///tmp/data.parquet',
        offset: null,
        size: null,
        content_type: null,
        checksum: null,
        inline: null,
      };
    assert.throws(() => recordValue(record), { status: 400 });
  }

  assert.deepEqual(recordValue({
    kind: 'timestamp', epochNanoseconds: 10n, withTimeZone: true,
  }), {
    kind: 'timestamp', epochNanoseconds: 10n, withTimeZone: true,
  });
  assert.deepEqual(recordValue({ kind: 'timestamp', epochNanoseconds: '10' }), {
    kind: 'struct', fields: { kind: 'timestamp', epochNanoseconds: '10' },
  });
  assert.deepEqual(recordValue({ kind: 'struct', fields: { value: 1 } }), {
    kind: 'struct', fields: { value: 1 },
  });
  assert.deepEqual(recordValue({ kind: 'struct', fields: [] }), {
    kind: 'struct', fields: { kind: 'struct', fields: [] },
  });
  assert.deepEqual(recordValue({ kind: 'list', elements: [1, 'two'] }), {
    kind: 'list', elements: [1, 'two'],
  });
  assert.deepEqual(recordValue({ kind: 'list', elements: {} }), {
    kind: 'struct', fields: { kind: 'list', elements: {} },
  });
  assert.deepEqual(recordValue({ kind: 'map', entries: [['key', 1]] }), {
    kind: 'map', entries: [['key', 1]],
  });
  assert.throws(() => recordValue({ kind: 'map', entries: [['key']] }), {
    status: 400,
  });
  assert.deepEqual(recordValue({ unknown: 1 }), {
    kind: 'struct', fields: { unknown: 1 },
  });
});

test('maps SQL codes to statuses, messages, and error types', () => {
  const cases = [
    ['ACCESS_DENIED', 403, 'Access denied', 'ForbiddenException'],
    [
      'TABLE_NOT_FOUND',
      404,
      'Table or namespace not found',
      'NoSuchTableException',
    ],
    [
      'CATALOG_NOT_FOUND',
      404,
      'Table or namespace not found',
      'NoSuchCatalogException',
    ],
    [
      'SNAPSHOT_NOT_FOUND',
      404,
      'Snapshot not found',
      'NoSuchSnapshotException',
    ],
    [
      'LIMIT_EXCEEDED',
      422,
      'A configured SQL limit was exceeded',
      'UnprocessableEntityException',
    ],
    [
      'NUMERIC_OUT_OF_RANGE',
      422,
      'Numeric value is outside the supported range',
      'UnprocessableEntityException',
    ],
    [
      'INVALID_ARGUMENT',
      400,
      'Invalid SQL statement or parameter',
      'BadRequestException',
    ],
    [
      'INVALID_OPERATION',
      400,
      'The SQL operation could not be applied',
      'IllegalStateException',
    ],
    ['SYNTAX_ERROR', 400, 'SQL syntax error', 'BadRequestException'],
    [
      'AMBIGUOUS_COLUMN',
      400,
      'SQL column reference is invalid',
      'BadRequestException',
    ],
    [
      'COLUMN_NOT_FOUND',
      400,
      'SQL column reference is invalid',
      'BadRequestException',
    ],
    [
      'CARDINALITY_VIOLATION',
      400,
      'SQL expression returned an invalid number of rows',
      'BadRequestException',
    ],
    ['DIVISION_BY_ZERO', 400, 'Division by zero', 'BadRequestException'],
    [
      'INVALID_ARRAY_INDEX',
      400,
      'SQL array index is invalid',
      'BadRequestException',
    ],
    [
      'MISSING_PARAMETER',
      400,
      'A required SQL parameter is missing',
      'BadRequestException',
    ],
    [
      'UNSUPPORTED_FEATURE',
      501,
      'The requested SQL feature is not supported',
      'UnsupportedOperationException',
    ],
    ['INTERNAL_ERROR', 500, 'Internal server error', 'InternalServerError'],
  ];

  for (const [sqlCode, status, message, type] of cases) {
    const error = { sqlCode };
    assert.equal(sqlStatus(error), status, sqlCode);
    assert.equal(sqlErrorMessage(error), message, sqlCode);
    assert.equal(sqlErrorType(error), type, sqlCode);
  }

  const positionedSyntaxError = Object.assign(
    new Error('parse error at line 12, column 7'),
    { sqlCode: 'SYNTAX_ERROR' },
  );
  assert.equal(
    sqlErrorMessage(positionedSyntaxError),
    'SQL syntax error at line 12, column 7',
  );
  assert.equal(
    sqlErrorMessage({ sqlCode: 'LIMIT_EXCEEDED', limitName: 'MaxRows' }),
    'SQL limit MaxRows was exceeded',
  );
  for (const limitName of [undefined, 5, 'max-rows']) {
    assert.equal(
      sqlErrorMessage({ sqlCode: 'LIMIT_EXCEEDED', limitName }),
      'A configured SQL limit was exceeded',
    );
  }
});

test('maps HTTP and Iceberg errors into SQL error codes', () => {
  for (const [status, code] of [
    [400, 'INVALID_ARGUMENT'],
    [403, 'ACCESS_DENIED'],
    [404, 'CATALOG_NOT_FOUND'],
    [409, 'INVALID_OPERATION'],
    [405, 'UNSUPPORTED_FEATURE'],
    [406, 'UNSUPPORTED_FEATURE'],
    [415, 'UNSUPPORTED_FEATURE'],
    [501, 'UNSUPPORTED_FEATURE'],
    [413, 'LIMIT_EXCEEDED'],
    [429, 'LIMIT_EXCEEDED'],
    [408, 'LIMIT_EXCEEDED'],
    [504, 'LIMIT_EXCEEDED'],
    [422, 'INVALID_ARGUMENT'],
  ]) {
    assert.equal(sqlErrorCode(new HttpError(status, 'request failed')), code);
  }
  assert.equal(sqlErrorCode(new HttpError(422, 'bad', 'SpecificException')),
    'INVALID_ARGUMENT');
  assert.equal(sqlErrorType(new HttpError(422, 'bad', 'SpecificException')),
    'SpecificException');
  assert.equal(sqlErrorMessage(new HttpError(408, 'timed out')),
    'SQL request timed out');
  assert.equal(sqlErrorMessage(new HttpError(504, 'timed out')),
    'SQL request timed out');
  assert.equal(sqlErrorMessage(new HttpError(429, 'busy')),
    'The service is at capacity');
  assert.equal(sqlErrorMessage(new HttpError(405, 'unsupported')),
    'The requested SQL feature is not supported');
  assert.equal(
    sqlErrorMessage(new HttpError(
      422,
      'bad request',
      undefined,
      undefined,
      false,
      'Specific SQL detail',
    )),
    'Specific SQL detail',
  );
  assert.equal(sqlErrorCode(new HttpError(599, 'unknown status')),
    'INTERNAL_ERROR');

  for (const [icebergCode, sqlCode, status, errorType, message] of [
    ['ACCESS_DENIED', 'ACCESS_DENIED'],
    ['CATALOG_NOT_FOUND', 'CATALOG_NOT_FOUND'],
    ['INTERNAL_ERROR', 'INTERNAL_ERROR'],
    ['INVALID_ARGUMENT', 'INVALID_ARGUMENT'],
    ['INVALID_METADATA', 'INVALID_ARGUMENT'],
    ['INVALID_RESPONSE', 'INVALID_RESPONSE'],
    ['INVALID_OPERATION', 'INVALID_OPERATION'],
    ['UNSUPPORTED_FEATURE', 'UNSUPPORTED_FEATURE'],
    ['CATALOG_ALREADY_EXISTS', 'INVALID_OPERATION'],
    ['COMMIT_BASE_REPLACED', 'INVALID_OPERATION'],
    ['COMMIT_CONFLICT', 'INVALID_OPERATION'],
    [
      'FILE_NOT_FOUND',
      'TABLE_NOT_FOUND',
      404,
      'NoSuchTableException',
      'Table or namespace not found',
    ],
    [
      'THROTTLED',
      'LIMIT_EXCEEDED',
      503,
      'TooManyRequestsException',
      'Service unavailable',
    ],
    [
      'SERVICE_UNAVAILABLE',
      'INTERNAL_ERROR',
      503,
      'ServiceUnavailableException',
      'Service unavailable',
    ],
  ]) {
    const error = new IcebergError(icebergCode);
    assert.equal(sqlErrorCode(error), sqlCode);
    if (status !== undefined) {
      assert.equal(sqlStatus(error), status);
      assert.equal(sqlErrorType(error), errorType);
      assert.equal(sqlErrorMessage(error), message);
    }
  }
  assert.equal(sqlStatus(new IcebergError('COMMIT_CONFLICT')), 409);
  assert.equal(sqlStatus(new IcebergError('COMMIT_BASE_REPLACED')), 409);
  assert.equal(sqlStatus(new Error('unexpected')), 500);

  const sqliteBusy = Object.assign(new Error('database busy'), { errcode: 5 });
  assert.equal(sqlStatus(sqliteBusy), 503);
  assert.equal(sqlErrorType(sqliteBusy), 'ServiceUnavailableException');
  assert.equal(sqlErrorMessage(sqliteBusy), 'Service unavailable');
});

test('closes SQL error responses only when the HTTP error asks for it', () => {
  const response = () => ({
    statusCode: 0,
    headersSent: false,
    shouldKeepAlive: true,
    headers: {},
    setHeader(name, value) {
      this.headers[name.toLowerCase()] = value;
    },
    writeHead(status, headers) {
      this.statusCode = status;
      this.headersSent = true;
      for (const [name, value] of Object.entries(headers)) {
        this.headers[name.toLowerCase()] = value;
      }
    },
    end(body) {
      this.body = Buffer.from(body).toString('utf8');
    },
  });

  const persistent = response();
  sendSqlError(persistent, new HttpError(400, 'bad request'));
  assert.equal(persistent.statusCode, 400);
  assert.equal(persistent.shouldKeepAlive, true);
  assert.equal(persistent.headers.connection, undefined);

  const closed = response();
  sendSqlError(
    closed,
    new HttpError(413, 'too large', undefined, undefined, true),
  );
  assert.equal(closed.statusCode, 413);
  assert.equal(closed.shouldKeepAlive, false);
  assert.equal(closed.headers.connection, 'close');
  assert.equal(JSON.parse(closed.body).error.sqlCode, 'LIMIT_EXCEEDED');
});
