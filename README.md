# runpool

Run async tasks with a **bounded concurrency limit**. Give it a list — or a stream — of
tasks and a limit `K`, and it runs at most `K` at once: the pool stays saturated, results
come back in input order, and errors, cancellation, retries, and progress are all handled.
Zero dependencies, fully typed.


```js
const { asyncPool } = require('runpool');

// at most 5 requests in flight; results stay in input order
const results = await asyncPool(5, urls.map((url) => () => fetch(url)));
```

## Why

The common way to cap concurrency is a `Promise.race` over the in-flight set, rebuilt on
every completion — `O(N·K)` scheduling work. `runpool` uses `K` long-lived worker loops
sharing one cursor instead: `O(N)` scheduling, `O(K)` live promises, no per-completion
bookkeeping, and a freed slot refilled on the very next microtask so the pool never idles
while work remains. A [runnable benchmark](benchmark/pool-vs-race.js) compares the two, and
[DESIGN.md](DESIGN.md) has the full reasoning.

## Install

```bash
npm install runpool
```

Or vendor the single file: copy `src/index.js` (and `index.d.ts` for types). Requires
Node 18+.

## API

### `asyncPool(limit, tasks, options)` → `Promise<results>`

Array in, results out **in input order**. Each task is called as `task({ index, signal })`
and may return a promise or a plain value.

| Option | Default | Meaning |
|---|---|---|
| `stopOnError` | `true` | `true`: `Promise.all` semantics — stop scheduling on first failure, let in-flight tasks settle, reject with the **lowest-indexed** error (annotated with `taskIndex` + `partialResults`). `false`: `Promise.allSettled` semantics — never rejects; each result is `{ status, value \| reason }`. |
| `signal` | `null` | An `AbortSignal`; when aborted, no new tasks start and the call rejects with partial results attached. |
| `onProgress` | `null` | Called `{ index, completed, total, inFlight, failed }` after each task settles. A throwing callback can't break the pool. |

### `asyncPoolStream(limit, source, options)` → `Promise<summary>`

Same scheduler, but pulls tasks **lazily** from a sync or async iterable, so memory stays
`O(limit)` no matter how many tasks there are — for work too large to hold as an array (a
multi-million-row backfill, a paged API).

```js
const summary = await asyncPoolStream(25, taskStream(), {
  onResult: (value, index) => { /* ... */ },
  onError:  (err, index)   => deadLetters.push({ index, err }),
  maxFailures: 100,          // circuit breaker
});
// → { processed, succeeded, failed, exhausted, firstError }
```

On early stop it calls `iterator.return()`, so the source generator's `finally` runs (e.g.
a DB cursor is released).

### `withRetry(task, options)` → `task`

Exponential backoff + jitter around a single task. Kept **outside** the pool on purpose: a
retrying task holds its slot, so retries never widen concurrency past the limit.

```js
const task = withRetry(() => db.writeBatch(rows), {
  retries: 4,
  isRetryable: (err) => err.code === 'DEADLOCK',
});
```

### `bufferAhead(source, size)` → async iterable

Bounded read-ahead for a slow async source, so the reader doesn't starve the pool. Pulls
are serialized (async iterators require it) while a few pages stay in flight.

## Examples

```bash
node examples/basic.js               # bounded fetch, ordered results, progress
node examples/settled.js             # allSettled-style: finish everything, inspect outcomes
node examples/streaming-backfill.js  # asyncPoolStream + bufferAhead + withRetry
```

## Benchmark

```bash
npm run bench
```

```text
  N=   50,000  K=  25   race     66.9 ms   pool    27.8 ms   2.4x   identical=true
  N=  100,000  K= 200   race     61.2 ms   pool    27.0 ms   2.3x   identical=true
```

Both runners return identical, input-ordered results; only scheduling cost differs.
(Numbers vary by machine — run it yourself.)

## Testing

```bash
npm test            # node --test
npm run test:strict # also fails on any escaped unhandled rejection
```

37 tests cover order preservation, limit enforcement across many limits, immediate slot
refill (deterministic + wall-clock), both error modes and lowest-index determinism,
abort/cancellation, progress, the streaming variant (lazy pull, async-iterable cleanup,
source failure, circuit breaker), read-ahead buffering, retry behaviour, and a 100k-task
scale check.

## License

[MIT](LICENSE) · see [CHANGELOG](CHANGELOG.md)
