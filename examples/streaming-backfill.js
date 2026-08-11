'use strict';

/*
 * Streaming backfill: apply a change across a large table with a bounded number
 * of concurrent writes, pulling pages lazily so nothing large is held in memory.
 * Combines asyncPoolStream (bounded concurrency over a stream), bufferAhead
 * (read-ahead so a slow reader doesn't starve the pool), and withRetry
 * (transient failures don't widen concurrency).
 *
 *   node examples/streaming-backfill.js
 */

const { asyncPoolStream, bufferAhead, withRetry } = require('../src');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A stubbed data source: pages of rows via keyset pagination, plus a write that
// has latency and an occasional transient (retryable) failure.
function createFakeTable(totalRows) {
  return {
    async *pages(batchSize) {
      let lastId = 0;
      while (lastId < totalRows) {
        const rows = [];
        for (let id = lastId + 1; id <= Math.min(lastId + batchSize, totalRows); id++) rows.push({ id });
        lastId += rows.length;
        await sleep(1); // network round-trip for one page
        yield rows;
      }
    },
    async writeBatch(rows) {
      await sleep(20 + Math.random() * 40);
      if (Math.random() < 0.03) throw Object.assign(new Error('deadlock'), { retryable: true });
      return rows.length;
    },
  };
}

async function main() {
  const CONCURRENCY = 20;
  const BATCH = 500;
  const table = createFakeTable(100_000);

  let written = 0;
  const deadLetters = [];

  async function* taskStream() {
    for await (const rows of bufferAhead(table.pages(BATCH), 8)) {
      yield withRetry(() => table.writeBatch(rows), {
        retries: 4,
        isRetryable: (err) => err && err.retryable === true,
      });
    }
  }

  const startedAt = Date.now();
  const summary = await asyncPoolStream(CONCURRENCY, taskStream(), {
    maxFailures: 100, // circuit breaker
    onResult: (n) => { written += n; },
    onError: (err, index) => deadLetters.push({ index, message: err.message }),
  });

  const elapsed = Date.now() - startedAt;
  console.log(`  batches processed : ${summary.processed}`);
  console.log(`  rows written      : ${written.toLocaleString()}`);
  console.log(`  failed batches    : ${summary.failed} (dead-lettered: ${deadLetters.length})`);
  console.log(`  elapsed           : ${elapsed} ms`);
  console.log(`  throughput        : ${Math.round((written / elapsed) * 1000).toLocaleString()} rows/s`);
}

main().catch((err) => { console.error(err); process.exitCode = 1; });
