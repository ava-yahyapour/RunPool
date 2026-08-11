'use strict';

/*
 * Bounded-concurrency fetch: run many requests, at most N at a time, and get
 * the results back in input order.
 *
 *   node examples/basic.js
 */

const { asyncPool } = require('../src');

// Stand-in for a real HTTP call.
const fakeFetch = (url) =>
  new Promise((resolve) => setTimeout(() => resolve({ url, status: 200 }), 50 + Math.random() * 150));

async function main() {
  const urls = Array.from({ length: 12 }, (_, i) => `https://api.example.com/items/${i}`);

  const results = await asyncPool(
    4, // at most 4 requests in flight
    urls.map((url) => () => fakeFetch(url)),
    { onProgress: ({ completed, total }) => process.stdout.write(`\r  ${completed}/${total} done`) }
  );

  console.log('\n');
  results.forEach((r, i) => console.log(`  [${i}] ${r.status} ${r.url}`));
  console.log('\n  results are in input order regardless of which finished first');
}

main().catch((err) => { console.error(err); process.exitCode = 1; });
