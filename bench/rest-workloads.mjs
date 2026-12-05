const primitiveSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: false, type: 'long' },
    { id: 2, name: 'category', required: false, type: 'string' },
    { id: 3, name: 'event_time', required: false, type: 'timestamptz' },
  ],
};

const minimalTable = {
  method: 'POST',
  route: 'tableCreate',
  body: { name: '{{unique}}', schema: primitiveSchema },
};

const dropUniqueTable = {
  method: 'DELETE',
  route: 'tableUnique',
  query: { purgeRequested: 'true' },
};

const removeCreatedTable = {
  ...dropUniqueTable,
  query: { purgeRequested: 'false' },
};

const createNamespace = {
  method: 'POST',
  route: 'namespaceCreate',
  body: {
    namespace: ['{{unique}}'],
    properties: { owner: 'benchmark', 'bench.run': '{{unique}}' },
  },
};

const deleteUniqueNamespace = {
  method: 'DELETE',
  route: 'namespaceUnique',
  successStatuses: [200, 204, 404],
};

const setTableProperties = {
  method: 'POST',
  route: 'table',
  body: {
    requirements: [
      { type: 'assert-table-uuid', uuid: '{{tableUuid}}' },
    ],
    updates: [
      {
        action: 'set-properties',
        updates: { 'bench.run': '{{unique}}' },
      },
    ],
  },
};

const tableUuidPreparation = {
  method: 'GET',
  route: 'table',
  capture: { tableUuid: '$body:$.metadata.table-uuid' },
};

function firstPage(route, pageSize) {
  return {
    method: 'GET',
    route,
    query: { pageSize, pageToken: '' },
  };
}

function pageTokenPreparation(route, pageSize, pageNumber, name) {
  return {
    method: 'GET',
    route,
    query: { pageSize, pageToken: '' },
    pagination: {
      tokenQueryParam: 'pageToken',
      tokenResponseField: 'next-page-token',
      captureTokenAtPage: pageNumber,
      captureTokenAs: name,
      stopAfterPage: pageNumber,
      maximumPages: pageNumber + 1,
    },
  };
}

function getTable(table, query) {
  return {
    method: 'GET',
    route: 'table',
    ...(query && { query }),
    ...(table && { variables: { table } }),
  };
}

function commitTableProperties(table) {
  return {
    ...setTableProperties,
    variables: { table },
  };
}

function createWorkload(id, steps, options = {}) {
  return { id, steps, successStatuses: [200, 204], ...options };
}

export function createWorkloads() {
  const wideFields = Array.from({ length: 200 }, (_, index) => ({
    id: index + 1,
    name: `column_${index}`,
    required: false,
    type: 'long',
  }));
  const wideTable = {
    method: 'POST',
    route: 'tableCreate',
    body: {
      name: '{{unique}}',
      schema: { type: 'struct', 'schema-id': 0, fields: wideFields },
      'partition-spec': {
        'spec-id': 0,
        fields: [
          {
            'source-id': 1,
            'field-id': 1000,
            name: 'id_identity',
            transform: 'identity',
          },
        ],
      },
      properties: Object.fromEntries(Array.from(
        { length: 20 },
        (_, index) => [`bench.property.${index}`, `value-${index}`],
      )),
    },
  };
  const mixedPlans = [
    {
      weight: 20,
      steps: [{ method: 'GET', route: 'table' }],
    },
    {
      weight: 20,
      steps: [{ method: 'GET', route: 'namespaceDetail' }],
    },
    {
      weight: 10,
      steps: [firstPage('tableList', 100)],
      variables: { namespace: 'bench-tables-10000' },
    },
    {
      weight: 10,
      steps: [firstPage('namespaceList', 100)],
    },
    {
      weight: 10,
      steps: [{ method: 'HEAD', route: 'table', variables: { table: 'bench-history' } }],
    },
    {
      weight: 20,
      steps: [commitTableProperties('bench-property-commit')],
      variables: { table: 'bench-property-commit' },
      conflictStatuses: [409],
    },
    {
      weight: 10,
      steps: [minimalTable, dropUniqueTable],
    },
  ];

  return [
    createWorkload('01-config-lookup', [
      { method: 'GET', route: 'config' },
    ]),
    createWorkload('02-empty-namespace-listing', [
      {
        method: 'GET',
        route: 'namespaceList',
        query: { parent: 'bench-empty-parent', pageSize: 100, pageToken: '' },
      },
    ], { fixture: 'an existing namespace with no children' }),
    createWorkload('03-small-namespace-first-page', [
      {
        method: 'GET',
        route: 'namespaceList',
        query: { parent: 'bench-small', pageSize: 100, pageToken: '' },
      },
    ]),
    createWorkload('04-large-namespace-first-page', [
      firstPage('namespaceList', 100),
    ], { fixture: '100000 namespaces' }),
    createWorkload('05-large-namespace-continuation', [{
      method: 'GET',
      route: 'namespaceList',
      query: { pageSize: 100, pageToken: '{{namespaceMiddleToken}}' },
    }], {
      fixture: '100000 namespaces',
      prepare: [pageTokenPreparation(
        'namespaceList',
        100,
        500,
        'namespaceMiddleToken',
      )],
    }),
    createWorkload('06-deep-namespace-listing', [
      {
        method: 'GET',
        route: 'namespaceList',
        query: {
          parent: 'level0\u001flevel1\u001flevel2\u001flevel3',
          pageSize: 100,
          pageToken: '',
        },
      },
    ], { fixture: '10000 descendants below a four-level namespace' }),
    createWorkload('07-namespace-create', [createNamespace], {
      cleanup: [deleteUniqueNamespace],
      cleanupAfterPhase: true,
    }),
    createWorkload('08-namespace-lookup', [
      { method: 'GET', route: 'namespaceDetail' },
    ], { variables: { namespace: 'bench-properties' } }),
    createWorkload('09-namespace-property-update', [{
      method: 'POST',
      route: 'namespaceProperties',
      body: {
        updates: { 'bench.run': '{{unique}}', 'bench.owner': 'benchmark' },
        removals: [],
      },
    }], { variables: { namespace: 'bench-properties' } }),
    createWorkload('10-empty-namespace-delete', [{
      method: 'DELETE',
      route: 'namespaceUnique',
    }], {
      clientSetup: [createNamespace],
      clientSetupIterations: 128,
      clientCleanup: [deleteUniqueNamespace],
      clientCleanupIterations: 128,
      maximumIterations: 128,
    }),
    createWorkload('11-empty-table-listing', [
      { method: 'GET', route: 'tableList' },
    ], { variables: { namespace: 'bench-empty-tables' } }),
    createWorkload('12-large-table-first-page', [
      firstPage('tableList', 100),
    ], {
      fixture: '10000 tables',
      variables: { namespace: 'bench-tables-10000' },
    }),
    createWorkload('13-large-table-middle-page', [{
      method: 'GET',
      route: 'tableList',
      query: { pageSize: 100, pageToken: '{{tableMiddleToken}}' },
    }], {
      fixture: '10000 tables',
      variables: { namespace: 'bench-tables-10000' },
      prepare: [pageTokenPreparation('tableList', 100, 50, 'tableMiddleToken')],
    }),
    createWorkload('14-large-table-final-page', [{
      method: 'GET',
      route: 'tableList',
      query: { pageSize: 100, pageToken: '{{tableFinalToken}}' },
    }], {
      fixture: '10000 tables',
      variables: { namespace: 'bench-tables-10000' },
      prepare: [pageTokenPreparation('tableList', 100, 99, 'tableFinalToken')],
    }),
    createWorkload('15-full-small-table-listing', [
      firstPage('tableList', 1000),
    ], {
      fixture: '1000 tables',
      variables: { namespace: 'bench-tables-1000' },
    }),
    createWorkload('16-full-large-table-listing', [{
      method: 'GET',
      route: 'tableList',
      query: { pageSize: 1000, pageToken: '' },
      pagination: {
        tokenQueryParam: 'pageToken',
        tokenResponseField: 'next-page-token',
        maximumPages: 1000,
      },
    }], {
      fixture: '100000 tables',
      variables: { namespace: 'bench-tables-100000' },
      measurement: { concurrency: [1, 8], durationMs: 60000, rounds: 2 },
      maximumIterations: 1,
    }),
    createWorkload('17-minimal-table-create', [minimalTable], {
      cleanup: [removeCreatedTable],
      cleanupAfterPhase: true,
    }),
    createWorkload('18-wide-table-create', [wideTable], {
      cleanup: [removeCreatedTable],
      cleanupAfterPhase: true,
    }),
    createWorkload('19-table-metadata-without-snapshots', [
      { method: 'GET', route: 'table' },
    ], { variables: { table: 'bench-no-snapshot' } }),
    createWorkload('20-cold-single-snapshot-load', [
      { method: 'GET', route: 'table' },
    ], {
      variables: { table: 'bench-single-snapshot' },
      measurement: { warmupMs: 0, rounds: 1, concurrency: [1] },
      maximumIterations: 1,
      cacheState:
        'restart-service-and-clear-persistent-validation-cache-before-run',
    }),
    createWorkload('21-warm-single-snapshot-load', [
      { method: 'GET', route: 'table' },
    ], { variables: { table: 'bench-single-snapshot' } }),
    createWorkload('22-cold-history-load', [
      { method: 'GET', route: 'table' },
    ], {
      variables: { table: 'bench-history' },
      fixture: '100 snapshots and manifest lists',
      measurement: { warmupMs: 0, rounds: 1, concurrency: [1] },
      maximumIterations: 1,
      cacheState:
        'restart-service-and-clear-persistent-validation-cache-before-run',
    }),
    createWorkload('23-warm-history-load', [
      { method: 'GET', route: 'table' },
    ], {
      variables: { table: 'bench-history' },
      fixture: '100 snapshots and manifest lists',
    }),
    createWorkload('24-referenced-snapshots-load', [
      getTable('bench-refs', { snapshots: 'refs' }),
    ], {
      fixture: '1000 snapshots and 10 retained refs',
    }),
    createWorkload('25-head-history-table', [
      { method: 'HEAD', route: 'table' },
    ], {
      variables: { table: 'bench-history' },
      fixture: '100 snapshots',
    }),
    createWorkload('26-etag-revalidation', [{
      method: 'GET',
      route: 'table',
      headers: { 'if-none-match': '{{tableEtag}}' },
      successStatuses: [304],
    }], {
      prepare: [{
        method: 'GET',
        route: 'table',
        capture: { tableEtag: '$header:etag' },
      }],
    }),
    createWorkload('27-table-registration', [
      {
        method: 'POST',
        route: 'tableRegister',
        body: {
          name: '{{unique}}',
          'metadata-location': '{{registerMetadataLocation}}',
        },
      },
      {
        method: 'DELETE',
        route: 'tableUnique',
        query: { purgeRequested: 'false' },
      },
    ], {
      clientScopedUnique: true,
      stepsByService: {
        'iceberg-catalog': [
          {
            method: 'POST',
            route: 'tableRegister',
            body: {
              name: '{{unique}}',
              'metadata-location': '{{registerMetadataLocation}}',
            },
          },
          { method: 'POST', route: 'tableUnregister' },
        ],
      },
      clientSetupByService: {
        'iceberg-catalog': [
          {
            method: 'POST',
            route: 'tableCreate',
            body: { name: '{{unique}}-source', schema: primitiveSchema },
            capture: {
              registerMetadataLocation: '$body:$.metadata-location',
            },
          },
          { method: 'POST', route: 'tableSourceUnregister' },
        ],
      },
      clientCleanupByService: {
        'iceberg-catalog': [
          {
            method: 'POST',
            route: 'tableUnregister',
            successStatuses: [200, 204, 404],
          },
          {
            method: 'POST',
            route: 'tableRegister',
            body: {
              name: '{{unique}}-source',
              'metadata-location': '{{registerMetadataLocation}}',
            },
          },
          {
            method: 'DELETE',
            route: 'tableSourceUnique',
            query: { purgeRequested: 'true' },
          },
        ],
      },
      clientSetup: [
        {
          method: 'POST',
          route: 'tableCreate',
          body: { name: '{{unique}}-source', schema: primitiveSchema },
          capture: {
            registerMetadataLocation: '$body:$.metadata-location',
          },
        },
        {
          method: 'DELETE',
          route: 'tableSourceUnique',
          query: { purgeRequested: 'false' },
        },
      ],
      clientCleanup: [
        {
          method: 'DELETE',
          route: 'tableUnique',
          query: { purgeRequested: 'false' },
          successStatuses: [200, 204, 404],
        },
        {
          method: 'POST',
          route: 'tableRegister',
          body: {
            name: '{{unique}}-source',
            'metadata-location': '{{registerMetadataLocation}}',
          },
        },
        {
          method: 'DELETE',
          route: 'tableSourceUnique',
          query: { purgeRequested: 'true' },
        },
      ],
    }),
    createWorkload('28-metadata-property-commit', [
      setTableProperties,
    ], {
      variables: { table: 'bench-property-commit' },
      prepare: [tableUuidPreparation],
      conflictStatuses: [409],
    }),
    createWorkload('29-rename-and-drop-lifecycle', [
      {
        method: 'POST',
        route: 'tableRename',
        body: {
          source: { namespace: ['analytics'], name: '{{unique}}' },
          destination: {
            namespace: ['analytics'],
            name: '{{unique}}-renamed',
          },
        },
      },
      {
        method: 'DELETE',
        route: 'tableUniqueRenamed',
        query: { purgeRequested: 'true' },
      },
    ], {
      clientSetup: [minimalTable],
      clientScopedUnique: true,
      clientCleanup: [
        {
          method: 'DELETE',
          route: 'tableUnique',
          query: { purgeRequested: 'true' },
          successStatuses: [200, 204, 404],
        },
        {
          method: 'DELETE',
          route: 'tableUniqueRenamed',
          query: { purgeRequested: 'true' },
          successStatuses: [200, 204, 404],
        },
      ],
      maximumIterations: 1,
    }),
    {
      id: '30-mixed-contention',
      mixByService: Object.fromEntries([
        'iceberg-catalog',
        'polaris',
        'lakekeeper',
      ].map((service) => [service, mixedPlans])),
      successStatuses: [200, 204],
      fixture: 'readable tables and namespaces plus one commit table',
      variables: { table: 'bench-property-commit' },
      prepare: [tableUuidPreparation],
    },
  ];
}
