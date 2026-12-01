import assert from 'node:assert/strict';
import test from 'node:test';
import { writeSqlJsonResult } from '../dist/catalog/sql/streaming.js';

test('validates SQL rows before sending a successful response', async () => {
  const response = {
    headersSent: false,
    destroyed: false,
    writableEnded: false,
    writeHead() {
      this.headersSent = true;
    },
    write() {
      return true;
    },
    end() {
      this.writableEnded = true;
    },
    destroy() {
      this.destroyed = true;
    },
  };

  await assert.rejects(
    writeSqlJsonResult(
      response,
      [],
      [[{ kind: 'decimal', coefficient: 1n, scale: 100_000_000 }]],
      new AbortController().signal,
    ),
    /outside the supported range/u,
  );
  assert.equal(response.headersSent, false);
});
