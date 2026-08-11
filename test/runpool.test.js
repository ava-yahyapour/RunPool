'use strict';

const { test } = require('node:test');
const assert = require('node:assert');

const {
  asyncPool,
  asyncPoolStream,
  bufferAhead,
  withRetry,
} = require('../src');

// ── test helpers ────────────────────────────────────────────────────────────

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
/** Yield to the macrotask queue so pending continuations can run. */
const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

const assertEqual = (actual, expected, message) => assert.deepStrictEqual(actual, expected, message);

async function rejects(promise, check, message = 'expected a rejection') {
  let error = null;
  try {
    await promise;
  } catch (err) {
    error = err;
  }
  assert.ok(error !== null, `${message} (got none)`);
  if (typeof check === 'function') {
    assert.ok(check(error), `${message} (rejection did not match: ${error && error.message})`);
  }
  return error;
}

function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function createConcurrencyTracker() {
  let current = 0;
  let peak = 0;
  return {
    enter() { current++; if (current > peak) peak = current; },
    exit() { current--; },
    get current() { return current; },
    get peak() { return peak; },
  };
}

/**
 * Build tasks that (a) record execution order, (b) track live concurrency, and
 * (c) finish in a scrambled order so an order-preserving result array is
 * actually being tested.
 */
function makeInstrumentedTasks(count, durationFor = (i) => (count - i) * 3) {
  const tracker = createConcurrencyTracker();
  const startOrder = [];
  const tasks = [];
  for (let i = 0; i < count; i++) {
    tasks.push(async () => {
      tracker.enter();
      startOrder.push(i);
      try {
        await sleep(durationFor(i));
        return `task-${i}`;
      } finally {
        tracker.exit();
      }
    });
  }
  return { tasks, tracker, startOrder };
}

// ── correctness ─────────────────────────────────────────────────────────────

test('returns results in INPUT order even when completion order is reversed', async () => {
  const { tasks } = makeInstrumentedTasks(10, (i) => (10 - i) * 5);
  const results = await asyncPool(3, tasks);
  assertEqual(results, Array.from({ length: 10 }, (_, i) => `task-${i}`), 'results follow input order');
});

test('runs every task exactly once', async () => {
  const runs = new Map();
  const tasks = Array.from({ length: 50 }, (_, i) => async () => {
    runs.set(i, (runs.get(i) || 0) + 1);
    await sleep(Math.random() * 5);
    return i;
  });
  const results = await asyncPool(7, tasks);
  assertEqual(results, Array.from({ length: 50 }, (_, i) => i), 'all values returned');
  assert.ok(runs.size === 50, 'every task ran');
  assert.ok([...runs.values()].every((n) => n === 1), 'no task ran twice');
});

test('accepts tasks that return plain (non-promise) values', async () => {
  const results = await asyncPool(2, [() => 1, () => 2, async () => 3]);
  assertEqual(results, [1, 2, 3], 'sync and async tasks mix freely');
});

// ── the concurrency limit is actually respected ─────────────────────────────

test('never exceeds the limit, and saturates it when there is work', async () => {
  const { tasks, tracker } = makeInstrumentedTasks(40, () => 10);
  await asyncPool(5, tasks);
  assert.ok(tracker.peak <= 5, `peak concurrency ${tracker.peak} must be <= 5`);
  assert.ok(tracker.peak === 5, `pool should reach the limit, peak was ${tracker.peak}`);
  assert.ok(tracker.current === 0, 'no task is left running');
});

test('limit is respected across many limits (1..12)', async () => {
  for (const limit of [1, 2, 3, 7, 12]) {
    const { tasks, tracker } = makeInstrumentedTasks(30, () => 2 + Math.random() * 6);
    await asyncPool(limit, tasks);
    assert.ok(tracker.peak <= limit, `limit ${limit}: peak was ${tracker.peak}`);
  }
});

test('limit=1 executes strictly sequentially', async () => {
  const { tasks, tracker, startOrder } = makeInstrumentedTasks(6, () => 3);
  await asyncPool(1, tasks);
  assert.ok(tracker.peak === 1, `peak was ${tracker.peak}`);
  assertEqual(startOrder, [0, 1, 2, 3, 4, 5], 'sequential start order');
});

test('limit larger than the task count produces only as many workers as tasks', async () => {
  const { tasks, tracker } = makeInstrumentedTasks(3, () => 5);
  const results = await asyncPool(100, tasks);
  assert.ok(tracker.peak === 3, `peak should cap at task count, was ${tracker.peak}`);
  assertEqual(results, ['task-0', 'task-1', 'task-2'], 'results intact');
});

test('limit=Infinity runs everything at once', async () => {
  const { tasks, tracker } = makeInstrumentedTasks(20, () => 5);
  await asyncPool(Infinity, tasks);
  assert.ok(tracker.peak === 20, `peak was ${tracker.peak}`);
});

// ── the pool is kept FULL (a freed slot is refilled immediately) ────────────

test('a freed slot is refilled on the next tick, not after the batch drains', async () => {
  const gates = Array.from({ length: 5 }, deferred);
  const started = [];
  const tasks = gates.map((gate, i) => () => { started.push(i); return gate.promise; });

  const poolPromise = asyncPool(2, tasks);
  await tick();
  assertEqual(started, [0, 1], 'exactly `limit` tasks start immediately');

  gates[0].resolve('a');
  await tick();
  assertEqual(started, [0, 1, 2], 'task 2 starts as soon as slot 0 frees — no batching');

  gates[1].resolve('b');
  await tick();
  assertEqual(started, [0, 1, 2, 3], 'and again');

  gates[2].resolve('c'); gates[3].resolve('d');
  await tick();
  assertEqual(started, [0, 1, 2, 3, 4], 'final task picked up');

  gates[4].resolve('e');
  assertEqual(await poolPromise, ['a', 'b', 'c', 'd', 'e'], 'ordered results');
});

test('throughput approaches the theoretical minimum (no idle slots)', async () => {
  const DURATION = 20, COUNT = 24, LIMIT = 6;
  const floor = Math.ceil(COUNT / LIMIT) * DURATION;
  const { tasks } = makeInstrumentedTasks(COUNT, () => DURATION);
  const started = Date.now();
  await asyncPool(LIMIT, tasks);
  const elapsed = Date.now() - started;
  assert.ok(elapsed >= floor * 0.8, `impossibly fast (${elapsed}ms) — check the test`);
  assert.ok(elapsed < floor * 2.2, `expected ~${floor}ms, took ${elapsed}ms — the pool is going idle`);
});

// ── edge cases ──────────────────────────────────────────────────────────────

test('empty task list resolves to an empty array', async () => {
  assertEqual(await asyncPool(5, []), [], 'empty in, empty out');
});

test('rejects invalid limits', async () => {
  await rejects(asyncPool(0, [() => 1]), (e) => e instanceof RangeError, 'limit 0');
  await rejects(asyncPool(-3, [() => 1]), (e) => e instanceof RangeError, 'negative limit');
  await rejects(asyncPool(2.5, [() => 1]), (e) => e instanceof TypeError, 'fractional limit');
  await rejects(asyncPool(NaN, [() => 1]), (e) => e instanceof TypeError, 'NaN limit');
  await rejects(asyncPool('5', [() => 1]), (e) => e instanceof TypeError, 'string limit');
  await rejects(asyncPool(undefined, [() => 1]), (e) => e instanceof TypeError, 'missing limit');
});

test('rejects a non-array task list', async () => {
  await rejects(asyncPool(2, null), (e) => e instanceof TypeError, 'null tasks');
  await rejects(asyncPool(2, 'nope'), (e) => e instanceof TypeError, 'string tasks');
  await rejects(asyncPool(2, { length: 2 }), (e) => e instanceof TypeError, 'array-like tasks');
});

test('a non-function entry fails that task only, with its index', async () => {
  const err = await rejects(
    asyncPool(2, [async () => 'ok', 'not-a-function', async () => 'ok']),
    (e) => e instanceof TypeError,
    'non-function entry'
  );
  assert.ok(err.taskIndex === 1, `taskIndex should be 1, got ${err.taskIndex}`);
});

// ── error handling ──────────────────────────────────────────────────────────

test('default mode rejects with the lowest-indexed error and stops scheduling', async () => {
  const started = [];
  const tasks = Array.from({ length: 20 }, (_, i) => async () => {
    started.push(i);
    await sleep(10);
    if (i === 2 || i === 5) throw new Error(`boom-${i}`);
    return i;
  });

  const err = await rejects(asyncPool(3, tasks), null, 'pool rejects');
  assert.ok(err.message === 'boom-2', `expected boom-2, got ${err.message}`);
  assert.ok(err.taskIndex === 2, `taskIndex should be 2, got ${err.taskIndex}`);
  assert.ok(Array.isArray(err.partialResults), 'partial results attached for resume');
  assert.ok(err.partialResults[0] === 0 && err.partialResults[1] === 1, 'completed work preserved');
  assert.ok(started.length < 20, `should not have started all 20 tasks, started ${started.length}`);
});

test('in-flight tasks are allowed to settle before the pool rejects', async () => {
  let finished = 0;
  const tasks = [
    async () => { await sleep(5); throw new Error('fail-fast'); },
    async () => { await sleep(40); finished++; return 'slow-1'; },
    async () => { await sleep(40); finished++; return 'slow-2'; },
  ];
  await rejects(asyncPool(3, tasks), (e) => e.message === 'fail-fast', 'rejects');
  assert.ok(finished === 2, `both in-flight tasks should complete, ${finished} did`);
});

test('stopOnError:false settles everything, allSettled-style', async () => {
  const tasks = [
    async () => 'a',
    async () => { throw new Error('b failed'); },
    async () => 'c',
  ];
  const results = await asyncPool(2, tasks, { stopOnError: false });
  assertEqual(results[0], { status: 'fulfilled', value: 'a' }, 'first fulfilled');
  assert.ok(results[1].status === 'rejected' && results[1].reason.message === 'b failed', 'second rejected in place');
  assertEqual(results[2], { status: 'fulfilled', value: 'c' }, 'third still ran');
});

test('stopOnError:false runs all tasks even with a 100% failure rate', async () => {
  const tasks = Array.from({ length: 15 }, (_, i) => async () => { throw new Error(`e${i}`); });
  const results = await asyncPool(4, tasks, { stopOnError: false });
  assert.ok(results.length === 15, 'all slots filled');
  assert.ok(results.every((r) => r.status === 'rejected'), 'all rejected');
});

test('a synchronous throw inside a task is treated as a rejection', async () => {
  const err = await rejects(
    asyncPool(2, [() => 'ok', () => { throw new Error('sync boom'); }]),
    (e) => e.message === 'sync boom',
    'sync throw is caught'
  );
  assert.ok(err.taskIndex === 1, 'index recorded');
});

test('the concurrency limit still holds while tasks are failing', async () => {
  const tracker = createConcurrencyTracker();
  const tasks = Array.from({ length: 40 }, (_, i) => async () => {
    tracker.enter();
    try {
      await sleep(3);
      if (i % 3 === 0) throw new Error(`e${i}`);
      return i;
    } finally { tracker.exit(); }
  });
  await asyncPool(4, tasks, { stopOnError: false });
  assert.ok(tracker.peak <= 4, `peak was ${tracker.peak}`);
});

// ── cancellation ────────────────────────────────────────────────────────────

test('a pre-aborted signal runs nothing', async () => {
  const controller = new AbortController();
  controller.abort();
  let ran = 0;
  await rejects(
    asyncPool(3, [async () => { ran++; }], { signal: controller.signal }),
    (e) => e.name === 'AbortError' || e.name === 'Error',
    'rejects immediately'
  );
  assert.ok(ran === 0, 'no task started');
});

test('aborting mid-run stops scheduling and reports partial results', async () => {
  const controller = new AbortController();
  let started = 0;
  const tasks = Array.from({ length: 30 }, (_, i) => async () => {
    started++;
    await sleep(10);
    return i;
  });
  const promise = asyncPool(4, tasks, { signal: controller.signal });
  await sleep(25);
  controller.abort();
  const err = await rejects(promise, null, 'aborted run rejects');
  assert.ok(started < 30, `should not have started all tasks, started ${started}`);
  assert.ok(err.partialResults !== undefined, 'partial results attached');
});

// ── progress ────────────────────────────────────────────────────────────────

test('onProgress fires once per task with monotonic counts', async () => {
  const events = [];
  const { tasks } = makeInstrumentedTasks(12, () => 2);
  await asyncPool(4, tasks, { onProgress: (e) => events.push(e) });
  assert.ok(events.length === 12, `expected 12 events, got ${events.length}`);
  assertEqual(events.map((e) => e.completed), Array.from({ length: 12 }, (_, i) => i + 1), 'monotonic');
  assert.ok(events.every((e) => e.total === 12), 'total reported');
});

test('a throwing onProgress callback cannot break the pool', async () => {
  const { tasks } = makeInstrumentedTasks(6, () => 1);
  const results = await asyncPool(2, tasks, { onProgress: () => { throw new Error('bad callback'); } });
  assert.ok(results.length === 6, 'pool completed anyway');
});

// ── streaming variant ───────────────────────────────────────────────────────

test('asyncPoolStream processes a lazy source without materializing it', async () => {
  const tracker = createConcurrencyTracker();
  let generated = 0;
  function* source() {
    for (let i = 0; i < 500; i++) {
      generated++;
      yield async () => {
        tracker.enter();
        try { await sleep(1); return i; } finally { tracker.exit(); }
      };
    }
  }
  const seen = [];
  const summary = await asyncPoolStream(10, source(), { onResult: (v) => seen.push(v) });
  assert.ok(summary.processed === 500, `processed ${summary.processed}`);
  assert.ok(summary.succeeded === 500, 'all succeeded');
  assert.ok(tracker.peak <= 10, `peak was ${tracker.peak}`);
  assert.ok(seen.length === 500, 'every result surfaced');
  assert.ok(generated === 500, 'source pulled lazily to completion');
});

test('asyncPoolStream pulls lazily — an infinite source is fine with a stop condition', async () => {
  let pulled = 0;
  function* infinite() {
    for (;;) { pulled++; yield async () => { throw new Error('always fails'); }; }
  }
  const summary = await asyncPoolStream(5, infinite(), { maxFailures: 20 });
  assert.ok(summary.failed >= 20, `failed ${summary.failed}`);
  assert.ok(pulled < 200, `should stop pulling promptly, pulled ${pulled}`);
  assert.ok(summary.exhausted === false, 'source was not exhausted');
});

test('asyncPoolStream works with async iterables and closes them on early stop', async () => {
  let closed = false;
  async function* source() {
    try {
      for (let i = 0; i < 100; i++) {
        await sleep(0);
        yield async () => i;
      }
    } finally { closed = true; }
  }
  const summary = await asyncPoolStream(4, source());
  assert.ok(summary.processed === 100, `processed ${summary.processed}`);
  assert.ok(closed === true, 'generator finalized');
});

test('asyncPoolStream surfaces a failing source as a fatal error', async () => {
  function* source() {
    yield async () => 1;
    throw new Error('cursor died');
  }
  const summary = await asyncPoolStream(3, source());
  assert.ok(summary.firstError && summary.firstError.message === 'cursor died', 'source error captured');
});

test('asyncPoolStream rejects Infinity as a limit', async () => {
  await rejects(asyncPoolStream(Infinity, []), (e) => e instanceof TypeError, 'unbounded stream limit');
});

test('bufferAhead keeps a bounded read-ahead window and preserves order', async () => {
  let produced = 0;
  let maxLead = 0;
  let consumed = 0;
  async function* source() {
    for (let i = 0; i < 30; i++) {
      produced++;
      maxLead = Math.max(maxLead, produced - consumed);
      await sleep(1);
      yield i;
    }
  }
  const seen = [];
  for await (const value of bufferAhead(source(), 4)) {
    seen.push(value);
    consumed++;
    await sleep(2);
  }
  assertEqual(seen, Array.from({ length: 30 }, (_, i) => i), 'order preserved');
  assert.ok(maxLead <= 6, `read-ahead should stay bounded, lead reached ${maxLead}`);
});

test('bufferAhead closes the source when the consumer stops early', async () => {
  let closed = false;
  async function* source() {
    try {
      for (let i = 0; ; i++) { await sleep(0); yield i; }
    } finally { closed = true; }
  }
  for await (const value of bufferAhead(source(), 4)) {
    if (value >= 3) break;
  }
  await sleep(10);
  assert.ok(closed === true, 'source generator finalized on early break');
});

test('bufferAhead lets the pool stay saturated despite a slow source', async () => {
  const tracker = createConcurrencyTracker();
  async function* slowSource() {
    for (let i = 0; i < 120; i++) {
      await sleep(1);                    // page fetch
      yield async () => {
        tracker.enter();
        try { await sleep(20); return i; } finally { tracker.exit(); }
      };
    }
  }
  await asyncPoolStream(15, bufferAhead(slowSource(), 8));
  assert.ok(tracker.peak === 15, `expected full saturation, peak was ${tracker.peak}`);
});

test('a throwing onResult callback does not miscount a successful task as failed', async () => {
  const summary = await asyncPoolStream(3, [async () => 'ok', async () => 'ok', async () => 'ok'], {
    onResult: () => { throw new Error('logging backend is down'); },
  });
  assert.ok(summary.succeeded === 3, `expected 3 succeeded, got ${summary.succeeded}`);
  assert.ok(summary.failed === 0, `expected 0 failed, got ${summary.failed}`);
});

// ── retry helper ────────────────────────────────────────────────────────────

test('withRetry retries transient failures and eventually succeeds', async () => {
  let attempts = 0;
  const task = withRetry(async () => {
    attempts++;
    if (attempts < 3) throw Object.assign(new Error('deadlock'), { retryable: true });
    return 'written';
  }, { retries: 5, baseDelayMs: 1, isRetryable: (e) => e.retryable });
  assert.ok(await task({}) === 'written', 'succeeded after retries');
  assert.ok(attempts === 3, `expected 3 attempts, got ${attempts}`);
});

test('withRetry does not retry non-retryable errors', async () => {
  let attempts = 0;
  const task = withRetry(async () => { attempts++; throw new Error('constraint violation'); },
    { retries: 5, baseDelayMs: 1, isRetryable: (e) => e.retryable === true });
  await rejects(task({}), (e) => e.message === 'constraint violation', 'propagates');
  assert.ok(attempts === 1, `expected 1 attempt, got ${attempts}`);
});

test('retries hold their slot — they never widen the concurrency window', async () => {
  const tracker = createConcurrencyTracker();
  const tasks = Array.from({ length: 20 }, () =>
    withRetry(async () => {
      tracker.enter();
      try {
        await sleep(2);
        if (Math.random() < 0.5) throw Object.assign(new Error('flaky'), { retryable: true });
        return 'ok';
      } finally { tracker.exit(); }
    }, { retries: 6, baseDelayMs: 1, isRetryable: (e) => e.retryable })
  );
  await asyncPool(4, tasks);
  assert.ok(tracker.peak <= 4, `peak was ${tracker.peak} — retries escaped the pool`);
});

// ── scale sanity ────────────────────────────────────────────────────────────

test('handles 100k trivial tasks without stack growth or quadratic slowdown', async () => {
  const tasks = Array.from({ length: 100_000 }, (_, i) => () => i);
  const started = Date.now();
  const results = await asyncPool(25, tasks);
  const elapsed = Date.now() - started;
  assert.ok(results.length === 100_000, 'all results');
  assert.ok(results[99_999] === 99_999, 'last result correct');
  assert.ok(elapsed < 8000, `took ${elapsed}ms — scheduler overhead looks non-linear`);
});
