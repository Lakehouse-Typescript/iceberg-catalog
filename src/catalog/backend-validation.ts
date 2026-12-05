const backendValidationCapability = Symbol(
  'iceberg-catalog.backend-validates-table-metadata',
);
const tableLocationOverlapCapability = Symbol(
  'iceberg-catalog.backend-validates-table-location-overlaps',
);

export function backendValidatesTableMetadata(
  backend: unknown,
): boolean {
  if (typeof backend !== 'object' || backend === null) {
    return false;
  }
  try {
    return Reflect.get(backend, backendValidationCapability) === true;
  } catch {
    return false;
  }
}

export function markBackendTableMetadataValidation<T extends object>(
  backend: T,
): T {
  Object.defineProperty(backend, backendValidationCapability, {
    value: true,
  });
  return backend;
}

export function backendValidatesTableLocationOverlaps(
  backend: unknown,
): boolean {
  if (typeof backend !== 'object' || backend === null) {
    return false;
  }
  try {
    return Reflect.get(backend, tableLocationOverlapCapability) === true;
  } catch {
    return false;
  }
}

export function markBackendTableLocationOverlapValidation<T extends object>(
  backend: T,
): T {
  Object.defineProperty(backend, tableLocationOverlapCapability, {
    value: true,
  });
  return backend;
}

export function inheritBackendTableMetadataValidation<T extends object>(
  source: unknown,
  target: T,
): T {
  return backendValidatesTableMetadata(source)
    ? markBackendTableMetadataValidation(target)
    : target;
}
