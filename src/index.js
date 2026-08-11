'use strict';

/*
 * async-pool — run async tasks with a bounded concurrency limit.
 *
 * Public API:
 *   asyncPool(limit, tasks, options)        — array in, ordered results out
 *   asyncPoolStream(limit, source, options) — same scheduler, streaming input
 *   bufferAhead(source, size)               — bounded read-ahead for a slow source
 *   withRetry(task, options)                — exponential backoff wrapper
 *   AbortError                              — thrown on abort
 *
 * Core design: instead of the common "Promise.race over a set of in-flight
 * promises", this uses a worker-pool approach — K long-lived worker loops that
 * pull from a shared cursor into the task array. A worker takes the next index,
 * awaits it, and immediately takes another, so a freed slot is refilled on the
 * next microtask; the pool is never idle while work remains. The whole run is
 * O(N) scheduling work with O(K) live promises, versus O(N*K) for the
 * race-based version. Results are written to results[index], so output order
 * always mirrors input order regardless of completion order. See DESIGN.md.
 */

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

class AbortError extends Error {
  constructor(message = 'The operation was aborted') {
    super(message);
    this.name = 'AbortError';
  }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function describe(value) {
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'object') return Object.prototype.toString.call(value);
  return String(value);
}

function assertValidLimit(limit, { allowInfinity = true } = {}) {
  if (allowInfinity && limit === Infinity) return;
  if (typeof limit !== 'number' || Number.isNaN(limit)) {
    throw new TypeError(`asyncPool: \`limit\` must be a number, received ${describe(limit)}`);
  }
  if (!Number.isInteger(limit)) {
    throw new TypeError(`asyncPool: \`limit\` must be an integer, received ${limit}`);
  }
  if (limit < 1) {
    throw new RangeError(`asyncPool: \`limit\` must be >= 1, received ${limit}`);
  }
}

function throwIfAborted(signal) {
  if (signal && signal.aborted) {
    throw signal.reason instanceof Error ? signal.reason : new AbortError();
  }
}

/** Attach diagnostic context to an error without changing its identity. */
function annotate(error, context) {
  if (error && typeof error === 'object') {
    for (const [key, value] of Object.entries(context)) {
      try {
        if (!(key in error)) error[key] = value;
      } catch {
        /* frozen / sealed error — diagnostics are best-effort */
      }
    }
  }
  return error;
}

function getIterator(source) {
  if (source == null) {
    throw new TypeError(`asyncPoolStream: \`source\` must be iterable, received ${describe(source)}`);
  }
  if (typeof source[Symbol.asyncIterator] === 'function') return source[Symbol.asyncIterator]();
  if (typeof source[Symbol.iterator] === 'function') return source[Symbol.iterator]();
  throw new TypeError(`asyncPoolStream: \`source\` must be (async) iterable, received ${describe(source)}`);
}

// ---------------------------------------------------------------------------
// asyncPool
// ---------------------------------------------------------------------------

/**
 * Run `tasks` with at most `limit` running concurrently.
 *
 * @param {number} limit            Max concurrent tasks. Positive integer, or Infinity.
 * @param {Array<Function>} tasks   Task factories. Each is called as
 *                                  task({ index, signal }) and may return a
 *                                  promise or a plain value.
 * @param {object} [options]
 * @param {boolean} [options.stopOnError=true]
 *        true  → Promise.all semantics: results is an array of raw values; on
 *                failure we stop scheduling new tasks, let in-flight ones settle,
 *                then reject with the lowest-indexed error (deterministic).
 *        false → Promise.allSettled semantics: never rejects for task failures;
 *                results[i] is { status: 'fulfilled', value } or
 *                { status: 'rejected', reason }.
 * @param {AbortSignal} [options.signal]     Stop scheduling new work when aborted.
 * @param {Function} [options.onProgress]    Called after each task settles.
 * @returns {Promise<Array>} results, in input order.
 *
 * NOTE: asyncPool is async, so argument-validation failures surface as
 * rejections, not synchronous throws. That is intentional; a single failure
 * channel is easier for callers than "sometimes throws, sometimes rejects".
 */
async function asyncPool(limit, tasks, options = {}) {
  const {
    stopOnError = true,
    signal = null,
    onProgress = null,
  } = options || {};

  assertValidLimit(limit);

  if (!Array.isArray(tasks)) {
    throw new TypeError(
      `asyncPool: \`tasks\` must be an array of functions, received ${describe(tasks)}. ` +
      'For inputs too large to materialize as an array, use asyncPoolStream().'
    );
  }

  const total = tasks.length;
  const results = new Array(total);
  if (total === 0) return results;          // edge case: nothing to do

  throwIfAborted(signal);                   // edge case: pre-aborted, run nothing

  let nextIndex = 0;     // shared cursor — the only mutable scheduling state
  let inFlight = 0;
  let completed = 0;
  let stopped = false;
  let firstFailureIndex = -1;
  const errors = new Map();                 // index -> reason

  const stop = () => { stopped = true; };
  if (signal) signal.addEventListener('abort', stop, { once: true });

  // A worker is a loop, not a recursive callback: no stack growth over 10M tasks.
  async function worker() {
    while (!stopped) {
      const index = nextIndex++;            // single-threaded JS => no lock needed
      if (index >= total) return;           // work exhausted; this worker retires

      const task = tasks[index];
      inFlight++;
      try {
        if (typeof task !== 'function') {
          throw new TypeError(`asyncPool: tasks[${index}] is not a function (received ${describe(task)})`);
        }
        // `await` accepts non-promise return values too, so tasks may be sync.
        const value = await task({ index, signal });
        results[index] = stopOnError ? value : { status: 'fulfilled', value };
      } catch (reason) {
        errors.set(index, reason);
        if (firstFailureIndex === -1 || index < firstFailureIndex) {
          firstFailureIndex = index;
        }
        if (stopOnError) {
          stop();                           // no NEW tasks; in-flight ones finish
        } else {
          results[index] = { status: 'rejected', reason };
        }
      } finally {
        inFlight--;
        completed++;
        if (onProgress) {
          // A misbehaving callback must not take down the pool.
          try {
            onProgress({ index, completed, total, inFlight, failed: errors.size });
          } catch { /* ignore */ }
        }
      }
    }
  }

  // Never produce more workers than there is work for.
  const workerCount = Math.min(limit, total);
  const workers = new Array(workerCount);
  for (let i = 0; i < workerCount; i++) workers[i] = worker();

  // Workers swallow task errors internally, so they never reject: awaiting all
  // of them guarantees zero orphaned promises and zero unhandled rejections.
  await Promise.all(workers);

  if (signal) signal.removeEventListener('abort', stop);

  if (signal && signal.aborted) {
    const err = signal.reason instanceof Error ? signal.reason : new AbortError();
    throw annotate(err, { partialResults: results, completed });
  }

  if (stopOnError && firstFailureIndex !== -1) {
    // Reject with the earliest-indexed failure rather than the first to reject
    // in wall-clock time: same input => same error, regardless of timing.
    const reason = errors.get(firstFailureIndex);
    throw annotate(reason, {
      taskIndex: firstFailureIndex,
      partialResults: results,   // resume point for a long-running backfill
      completed,
    });
  }

  return results;
}

// ---------------------------------------------------------------------------
// bufferAhead — bounded read-ahead for a slow async source
// ---------------------------------------------------------------------------

/**
 * Read-ahead buffer for an async source.
 *
 * Pulls from a source are necessarily serialized, so if fetching a page costs
 * f ms and a write costs w ms, K workers can only stay saturated while K·f < w.
 * With f=1ms and w=20ms you stall out around 20 workers — the pool looks like it
 * is "not reaching the limit" when really the reader is the bottleneck. Keeping
 * a few pages in flight decouples the two.
 *
 * Requires a source whose iterator queues concurrent next() calls — async
 * generators do this per spec.
 */
async function* bufferAhead(source, size = 4) {
  const iterator = getIterator(source);
  const queue = [];
  let finished = false;

  try {
    for (;;) {
      while (!finished && queue.length < size) {
        const pending = Promise.resolve(iterator.next());
        pending.catch(() => {});     // pre-handle: we may abandon this on early exit
        queue.push(pending);
      }
      if (queue.length === 0) return;
      const step = await queue.shift();
      if (step.done) { finished = true; return; }
      yield step.value;
    }
  } finally {
    finished = true;
    await Promise.allSettled(queue);
    if (typeof iterator.return === 'function') {
      try { await iterator.return(); } catch { /* best effort */ }
    }
  }
}

// ---------------------------------------------------------------------------
// asyncPoolStream — same scheduler, unbounded input
// ---------------------------------------------------------------------------

/**
 * Bounded-concurrency runner for a task *stream*. Pulls lazily from a sync or
 * async iterable, so memory is O(K) rather than O(N): a 10M-row backfill never
 * materializes 10M closures or 10M results.
 *
 * Results are handed to `onResult` as they settle instead of being collected.
 *
 * @param {number} limit                     Max concurrent tasks (Infinity not allowed here).
 * @param {Iterable|AsyncIterable} source    Yields task factories.
 * @param {object} [options]
 * @param {Function} [options.onResult]      Called with (value, index) per success.
 * @param {Function} [options.onError]       Called with (error, index) per failure.
 * @param {number}   [options.maxFailures]   Stop after this many failures (circuit breaker).
 * @param {AbortSignal} [options.signal]
 * @param {Function} [options.onProgress]
 * @returns {Promise<{processed, succeeded, failed, exhausted, firstError}>}
 */
async function asyncPoolStream(limit, source, options = {}) {
  const {
    onResult = null,
    onError = null,
    maxFailures = Infinity,
    signal = null,
    onProgress = null,
  } = options || {};

  assertValidLimit(limit, { allowInfinity: false });
  const iterator = getIterator(source);
  throwIfAborted(signal);

  let nextIndex = 0;
  let processed = 0;
  let succeeded = 0;
  let failed = 0;
  let exhausted = false;
  let stopped = false;
  let firstError = null;

  const stop = () => { stopped = true; };
  if (signal) signal.addEventListener('abort', stop, { once: true });

  // Async iterators must not be advanced concurrently, and K workers all want
  // the next item. Serialize pulls through a promise chain — cheap and correct.
  let chain = Promise.resolve();
  function pull() {
    const pending = chain.then(async () => {
      if (stopped || exhausted) return null;
      const step = await iterator.next();
      if (step.done) { exhausted = true; return null; }
      return { task: step.value, index: nextIndex++ };
    });
    chain = pending.then(() => undefined, () => undefined);
    return pending;
  }

  async function worker() {
    while (!stopped) {
      let item;
      try {
        item = await pull();
      } catch (err) {
        // The *source* failed (e.g. the DB cursor died) — that is fatal.
        firstError = firstError || err;
        stop();
        return;
      }
      if (!item) return;

      try {
        if (typeof item.task !== 'function') {
          throw new TypeError(`asyncPoolStream: task at index ${item.index} is not a function`);
        }
        const value = await item.task({ index: item.index, signal });
        succeeded++;
        if (onResult) {
          // A broken onResult must not be mistaken for a broken task — the same
          // "a callback can't corrupt bookkeeping" rule applied to onError/onProgress.
          try { await onResult(value, item.index); } catch { /* ignore */ }
        }
      } catch (err) {
        failed++;
        firstError = firstError || err;
        if (onError) {
          try { await onError(err, item.index); } catch { /* ignore */ }
        }
        if (failed >= maxFailures) stop();   // circuit breaker
      } finally {
        processed++;
        if (onProgress) {
          try { onProgress({ processed, succeeded, failed }); } catch { /* ignore */ }
        }
      }
    }
  }

  const workers = new Array(limit);
  for (let i = 0; i < limit; i++) workers[i] = worker();
  await Promise.all(workers);

  if (signal) signal.removeEventListener('abort', stop);

  // Release the underlying cursor / connection when we stopped early.
  if (!exhausted && typeof iterator.return === 'function') {
    try { await iterator.return(); } catch { /* best effort */ }
  }

  if (signal && signal.aborted) {
    throw annotate(
      signal.reason instanceof Error ? signal.reason : new AbortError(),
      { processed, succeeded, failed }
    );
  }

  return { processed, succeeded, failed, exhausted, firstError };
}

// ---------------------------------------------------------------------------
// withRetry — transient-failure handling belongs in the task, not the pool
// ---------------------------------------------------------------------------

/**
 * Wrap a task with exponential backoff + randomized delay (jitter).
 *
 * Deliberately NOT built into asyncPool: the pool's job is admission control.
 * Keeping retry outside means a retrying task holds its slot for the whole retry
 * sequence, which is exactly what you want against a struggling dependency —
 * retries do not add concurrency beyond the limit.
 *
 * @param {Function} task
 * @param {object} [options]
 * @param {number}   [options.retries=3]
 * @param {number}   [options.baseDelayMs=25]
 * @param {number}   [options.maxDelayMs=2000]
 * @param {Function} [options.isRetryable] Predicate (err) => boolean.
 */
function withRetry(task, { retries = 3, baseDelayMs = 25, maxDelayMs = 2000, isRetryable = () => true } = {}) {
  return async function retryingTask(ctx) {
    let attempt = 0;
    for (;;) {
      try {
        return await task(ctx);
      } catch (err) {
        if (attempt >= retries || !isRetryable(err)) {
          throw annotate(err, { attempts: attempt + 1 });
        }
        const ceiling = Math.min(maxDelayMs, baseDelayMs * 2 ** attempt);
        // Random delay within the backoff ceiling avoids a retry thundering herd.
        await sleep(Math.random() * ceiling);
        attempt++;
      }
    }
  };
}

module.exports = {
  asyncPool,
  asyncPoolStream,
  bufferAhead,
  withRetry,
  AbortError,
};
