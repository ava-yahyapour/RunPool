# Design notes

## 1. Why a worker pool instead of `Promise.race`?

The textbook bounded-concurrency implementation keeps a `Set` of in-flight promises and
calls `await Promise.race(executing)` whenever the set reaches the limit. It works, but it
is `O(N·K)`: every completion rebuilds a race over `K` promises, and each of those attaches
a fresh callback to every pending promise. At `N = 20,000` batches and `K = 25` that is
half a million redundant callbacks.

Here, `K` worker loops share one integer cursor into the task array. Each worker does
`take index → await → repeat`. Total scheduling work is `O(N)`, live promises are `O(K)`,
and there is no per-completion bookkeeping. The loop is iterative rather than recursive, so
a 10M-task run cannot grow the stack.

JavaScript's single-threaded event loop is what makes `nextIndex++` safe: the
read-modify-write cannot be interleaved, so no mutex is needed. That is worth stating,
because the same design in a multi-threaded language would need one.

## 2. How throughput is maximized

A slot is refilled in the same microtask in which it frees: the worker's `await` resolves
and the loop immediately takes the next index. There is no batching, no waiting for a
"wave" to drain, no timer. The pool is idle only when the task list is exhausted. Two tests
prove this — a deterministic one using manually-resolved promises (a freed slot is filled
before the next macrotask), and a wall-clock one asserting that `N` tasks of duration `d`
finish within a small factor of the `ceil(N/K)·d` floor.

Deliberately excluded from the pool: retries and rate limiting. Retry lives in `withRetry`,
wrapping the task, so a retrying task keeps holding its slot; retries can never push real
concurrency above `K`, which is exactly what you want when a dependency is already unhappy.
A per-second rate limit would compose the same way, as a token-bucket wrapper.

## 3. Order preservation

Results are written to `results[index]`, never pushed. Output order equals input order
regardless of completion order, and the array is preallocated so there is no repeated
resizing. Execution *start* order is also input order (workers take the cursor in
sequence); only completion order varies. For a backfill this matters — it makes "everything
before index i is done" a meaningful, resumable statement.

## 4. Error semantics

Two modes, mirroring `Promise.all` / `Promise.allSettled` so nothing is novel:

- `stopOnError: true` (default): stop scheduling on the first failure, let in-flight tasks
  settle (never orphan an in-flight write), then reject. The error is annotated with
  `taskIndex` and `partialResults`, which is the resume point for a long backfill.
- `stopOnError: false`: `results[i]` is `{ status, value | reason }`. This is what a
  backfill usually wants — one poisoned row should not abandon the other 9,999,999.

The rejection is the *lowest-indexed* failure rather than the first to reject in wall-clock
time. Same input, same error, every run — much easier to test and to alert on.

Workers catch everything internally and never reject, so `Promise.all` over the workers
cannot leave an orphaned rejection. The test suite installs an `unhandledRejection` guard
(`node --test --unhandled-rejections=strict`) and fails if anything escapes.

## 5. When the task list is too large to hold in memory

10M tasks as an array of closures is roughly a gigabyte of heap before a single write
happens, plus a 10M-element results array. The array-based signature is the wrong shape at
that size, so `asyncPoolStream` takes a sync or async *iterable* and pulls lazily: at any
instant it holds `K` tasks and no result history. Memory becomes `O(K)` instead of `O(N)`.

Two details that matter in production:

- Async iterators must not be advanced concurrently, and `K` workers all want the next
  item. Pulls are serialized through a promise chain.
- On early stop, `iterator.return()` is called so the generator's `finally` runs and the
  DB cursor / connection is released. (Tested.)

The source itself should page with **keyset** pagination
(`WHERE id > :lastId ORDER BY id LIMIT :n`), never `OFFSET` — `OFFSET 9,000,000` makes the
database walk nine million rows to skip them. The demo's `streamUserBatches` shows the
shape.

Batching is the other half: at ~10ms per round trip, 10M single-row updates at concurrency
25 is roughly 70 hours of pure latency. 500-row batched `UPDATE`s at the same concurrency
bring that to minutes. The pool's unit of work should be a batch, not a row — the tuning
knob is `batch size × K` against the database's tolerance, watching replication lag and
lock time.

Beyond a single process, the same shape distributes: replace the in-memory cursor with a
claimable work-queue table or a message queue, keep the per-worker concurrency limit, and
let the total be enforced by `(workers × per-worker limit)` or a shared token bucket.

## 6. Roadmap

Correctness / safety
- Idempotent writes and checkpointing: persist the last completed batch boundary so a
  crashed job resumes instead of restarting. `WHERE new_column IS NULL` predicates make
  re-runs harmless.
- A dead-letter sink for permanently failed items, capturing the input and the error so
  failures are inspectable and replayable. `onError` is the hook.
- Distinguish retryable (deadlock, timeout, connection reset) from terminal (constraint
  violation) errors via `withRetry`'s `isRetryable`.
- Per-task timeout wired to an `AbortSignal`, so one hung dependency cannot permanently
  hold a slot.

Operability
- Structured logging and metrics: in-flight gauge, latency histogram, throughput, error
  rate by class — `onProgress` is where these plug in.
- Adaptive concurrency (AIMD): shrink the limit when a downstream dependency shows stress
  (e.g. replication lag) rather than running a fixed limit blindly.
- Graceful shutdown: SIGTERM → abort → in-flight work drains → checkpoint → exit. Already
  wired via `options.signal`.

Packaging
- Property-based tests for the scheduler invariants.
- Optional ESM build alongside the current CommonJS entry.
