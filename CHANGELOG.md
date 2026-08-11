# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0]

### Added
- `asyncPool(limit, tasks, options)` — bounded-concurrency runner for an array of tasks,
  with input-ordered results, `stopOnError` (all / allSettled) semantics, abort support,
  and a progress callback.
- `asyncPoolStream(limit, source, options)` — the same scheduler over a sync or async
  iterable, with O(limit) memory, `onResult` / `onError` callbacks, and a `maxFailures`
  circuit breaker.
- `bufferAhead(source, size)` — bounded read-ahead so a slow source doesn't starve the pool.
- `withRetry(task, options)` — exponential backoff + jitter that holds its pool slot.
- TypeScript declarations (`index.d.ts`).
- Benchmark comparing the worker-pool scheduler against a `Promise.race` pool.
