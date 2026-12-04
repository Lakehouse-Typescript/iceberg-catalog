import assert from 'node:assert/strict';
import test from 'node:test';
import {
  isMissingFileError,
  validateLatestTable,
} from '../dist/metadata/latest-validation.js';

function missingFileError() {
  return Object.assign(new Error('metadata file is missing'), {
    code: 'ENOENT',
  });
}

test('recognizes direct, nested, and non-missing errors', () => {
  assert.equal(isMissingFileError(missingFileError()), true);
  assert.equal(
    isMissingFileError({ cause: { cause: missingFileError() } }),
    true,
  );
  assert.equal(isMissingFileError(new Error('unrelated failure')), false);
  assert.equal(isMissingFileError(null), false);

  let deepCause = 'end of chain';
  for (let depth = 0; depth < 8; depth += 1) {
    deepCause = { cause: deepCause };
  }
  assert.equal(isMissingFileError(deepCause), false);
});

test('validates again when a missing file belongs to stale metadata', async () => {
  const initial = { metadataLocation: 'metadata-v1.json' };
  const latest = { metadataLocation: 'metadata-v2.json' };
  let attempts = 0;

  const result = await validateLatestTable(
    initial,
    async (table) => {
      attempts += 1;
      if (table === initial) {
        throw missingFileError();
      }
    },
    async () => latest,
  );

  assert.equal(result, latest);
  assert.equal(attempts, 2);
});

test('rejects missing files when the metadata pointer has not moved', async () => {
  const current = { metadataLocation: 'metadata-v1.json' };
  const failure = missingFileError();
  let reloads = 0;

  await assert.rejects(
    validateLatestTable(
      current,
      async () => {
        throw failure;
      },
      async () => {
        reloads += 1;
        return current;
      },
    ),
    (error) => error === failure,
  );
  assert.equal(reloads, 1);
});

test('rethrows unchanged metadata failures and stops after bounded retries', async () => {
  const current = { metadataLocation: 'metadata-v1.json' };
  const missing = missingFileError();

  await assert.rejects(
    validateLatestTable(
      current,
      async () => {
        throw missing;
      },
      async () => ({}),
    ),
    (error) => error === missing,
  );

  const changedTable = (revision) => ({
    metadataLocation: `metadata-${revision}.json`,
  });
  let reloads = 0;
  let validations = 0;
  await assert.rejects(
    validateLatestTable(
      current,
      async () => {
        validations += 1;
        throw missing;
      },
      async () => changedTable(++reloads),
    ),
    (error) => error === missing,
  );
  assert.equal(reloads, 3);
  assert.equal(validations, 4);
});
