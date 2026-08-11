/**
 * runpool — run async tasks with a bounded concurrency limit.
 */

export interface TaskContext {
  /** The task's position in the input (array index, or stream pull order). */
  index: number;
  /** The abort signal passed to the pool, if any. */
  signal: AbortSignal | null;
}

/** A unit of work. May return a value or a promise; may be sync or async. */
export type Task<T> = (ctx: TaskContext) => T | Promise<T>;

export interface PoolProgress {
  index: number;
  completed: number;
  total: number;
  inFlight: number;
  failed: number;
}

export interface AsyncPoolOptions {
  /**
   * true  (default): Promise.all semantics — stop scheduling on the first
   *                  failure, let in-flight tasks settle, then reject with the
   *                  lowest-indexed error (annotated with `taskIndex` and
   *                  `partialResults`).
   * false:           Promise.allSettled semantics — never rejects for task
   *                  failures; each result is a SettledResult.
   */
  stopOnError?: boolean;
  /** Abort signal; when aborted, no new tasks are scheduled. */
  signal?: AbortSignal | null;
  /** Called after each task settles. A throwing callback cannot break the pool. */
  onProgress?: (progress: PoolProgress) => void;
}

export type SettledResult<T> =
  | { status: 'fulfilled'; value: T }
  | { status: 'rejected'; reason: unknown };

/**
 * Run `tasks` with at most `limit` running concurrently, returning results in
 * input order. With `{ stopOnError: false }` the result is an array of
 * SettledResult; otherwise it is an array of resolved values.
 */
export function asyncPool<T>(
  limit: number,
  tasks: Array<Task<T>>,
  options: AsyncPoolOptions & { stopOnError: false }
): Promise<Array<SettledResult<T>>>;
export function asyncPool<T>(
  limit: number,
  tasks: Array<Task<T>>,
  options?: AsyncPoolOptions
): Promise<T[]>;

export interface AsyncPoolStreamOptions<T> {
  /** Called with (value, index) as each task succeeds. */
  onResult?: (value: T, index: number) => void | Promise<void>;
  /** Called with (error, index) as each task fails. */
  onError?: (error: unknown, index: number) => void | Promise<void>;
  /** Stop pulling new work after this many failures (circuit breaker). */
  maxFailures?: number;
  signal?: AbortSignal | null;
  onProgress?: (progress: { processed: number; succeeded: number; failed: number }) => void;
}

export interface AsyncPoolStreamSummary {
  processed: number;
  succeeded: number;
  failed: number;
  /** True when the source ran to completion (as opposed to stopping early). */
  exhausted: boolean;
  firstError: unknown;
}

/**
 * Bounded-concurrency runner for a task *stream*. Pulls lazily from a sync or
 * async iterable, so memory stays O(limit) regardless of task count. `Infinity`
 * is not accepted as a limit here.
 */
export function asyncPoolStream<T>(
  limit: number,
  source: Iterable<Task<T>> | AsyncIterable<Task<T>>,
  options?: AsyncPoolStreamOptions<T>
): Promise<AsyncPoolStreamSummary>;

/**
 * Bounded read-ahead for a slow async source: keeps up to `size` pulls in
 * flight while preserving order, and releases the source on early exit.
 */
export function bufferAhead<T>(
  source: Iterable<T> | AsyncIterable<T>,
  size?: number
): AsyncGenerator<T, void, unknown>;

export interface RetryOptions {
  retries?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  isRetryable?: (error: unknown) => boolean;
}

/**
 * Wrap a task with exponential backoff + jitter. Kept outside the pool on
 * purpose: a retrying task holds its slot, so retries never widen concurrency
 * past the limit.
 */
export function withRetry<T>(task: Task<T>, options?: RetryOptions): Task<T>;

export class AbortError extends Error {
  constructor(message?: string);
}
