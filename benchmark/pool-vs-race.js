'use strict';

/*
 * Reproducible benchmark for the core design claim: a shared-cursor worker pool
 * schedules in O(N) work with O(K) live promises, while the common
 * "Promise.race over the in-flight set" rebuilds a K-way race on every
 * completion — O(N*K) — so its per-task overhead grows with the limit.
 *
 *   node benchmark/pool-vs-race.js
 *
 * Both runners produce identical, input-ordered results; only scheduling cost
 * differs. Tasks resolve immediately so we measure the scheduler, not the work.
 */

const { asyncPool } = require('../src');

// The textbook race-based bounded pool, implemented here for comparison only.
async function racePool(limit, tasks) {
  const results = new Array(tasks.length);
  const executing = new Set();
  for (let i = 0; i < tasks.length; i++) {
    const p = Promise.resolve()
      .then(() => tasks[i]())
      .then((v) => { results[i] = v; executing.delete(p); });
    executing.add(p);
    if (executing.size >= limit) {
      await Promise.race(executing); // rebuilds a race over all in-flight promises
    }
  }
  await Promise.all(executing);
  return results;
}

async function time(fn) {
  const start = process.hrtime.bigint();
  const out = await fn();
  const ms = Number(process.hrtime.bigint() - start) / 1e6;
  return { ms, out };
}

const median = (xs) => xs.slice().sort((a, b) => a - b)[Math.floor(xs.length / 2)];

async function measure(fn, runs = 5) {
  await fn();                     // warmup (JIT + first-GC), discarded
  const samples = [];
  let out;
  for (let i = 0; i < runs; i++) {
    const r = await time(fn);
    samples.push(r.ms);
    out = r.out;
  }
  return { ms: median(samples), out };
}

async function run(n, k) {
  const makeTasks = () => Array.from({ length: n }, (_, i) => () => i);

  const race = await measure(() => racePool(k, makeTasks()));
  const pool = await measure(() => asyncPool(k, makeTasks()));

  const identical =
    race.out.length === pool.out.length && race.out.every((v, i) => v === pool.out[i]);

  const speedup = race.ms / pool.ms;
  console.log(
    `  N=${n.toLocaleString().padStart(9)}  K=${String(k).padStart(4)}   ` +
    `race ${race.ms.toFixed(1).padStart(8)} ms   ` +
    `pool ${pool.ms.toFixed(1).padStart(7)} ms   ` +
    `${speedup.toFixed(1)}x   ` +
    `identical=${identical}`
  );
}

async function main() {
  console.log('worker pool vs Promise.race — scheduling overhead (immediate tasks)\n');
  for (const [n, k] of [
    [50_000, 25],
    [50_000, 100],
    [100_000, 50],
    [100_000, 200],
  ]) {
    await run(n, k);
  }
  console.log('\n  Identical results; the pool avoids the race version\'s per-completion');
  console.log('  O(K) rescheduling, so its overhead stays flat as K grows.');
}

main().catch((err) => { console.error(err); process.exitCode = 1; });
