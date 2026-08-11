'use strict';

/*
 * allSettled-style: run everything to completion even when some tasks fail, and
 * inspect each outcome. Useful when one bad item shouldn't abort the rest.
 *
 *   node examples/settled.js
 */

const { asyncPool } = require('../src');

async function main() {
  const tasks = [
    async () => 'ok: A',
    async () => { throw new Error('B is broken'); },
    async () => 'ok: C',
    async () => { throw new Error('D timed out'); },
    async () => 'ok: E',
  ];

  const results = await asyncPool(2, tasks, { stopOnError: false });

  for (const [i, r] of results.entries()) {
    if (r.status === 'fulfilled') console.log(`  [${i}] ✓ ${r.value}`);
    else console.log(`  [${i}] ✗ ${r.reason.message}`);
  }

  const failed = results.filter((r) => r.status === 'rejected').length;
  console.log(`\n  ${results.length - failed} succeeded, ${failed} failed — nothing was skipped`);
}

main().catch((err) => { console.error(err); process.exitCode = 1; });
