import { performance } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';

// Adapter may signal a rate limit only if the operation is known not to have
// made any change. An unknown write outcome must be an ordinary error instead.
export class RateLimitError extends Error {
  constructor(retryAfterMs = 0) {
    if (!Number.isSafeInteger(retryAfterMs) || retryAfterMs < 0) {
      throw new TypeError('retryAfterMs must be a nonnegative safe integer');
    }
    super('Rate limited before operation took effect');
    this.name = 'RateLimitError';
    this.retryAfterMs = retryAfterMs;
  }
}

class ExhaustedRateLimit extends Error {}
class QueueAborted extends Error {}

const own = (obj, key) => Object.hasOwn(obj, key);
function identifier(value, name) {
  if (typeof value !== 'string' || value.length === 0 || value.length > 512 || value.trim() !== value) {
    throw new TypeError(`${name} must be a nonempty string of at most 512 characters with no surrounding whitespace`);
  }
  return value;
}
function nonnegative(value, name) {
  if (!Number.isSafeInteger(value) || value < 0) throw new TypeError(`${name} must be a nonnegative safe integer`);
  return value;
}
function plainObject(value) {
  return value !== null && typeof value === 'object' && [Object.prototype, null].includes(Object.getPrototypeOf(value));
}
function normalizedJob(input) {
  if (!plainObject(input)) throw new TypeError('job must be a plain object');
  const allowed = ['id', 'target', 'expectedVersion', 'expectedQuantity', 'quantity'];
  if (Reflect.ownKeys(input).some((key) => !allowed.includes(key))) throw new TypeError('unknown job property');
  for (const key of ['id', 'target', 'expectedVersion', 'quantity']) {
    if (!own(input, key)) throw new TypeError(`missing ${key}`);
  }
  return Object.freeze({
    id: identifier(input.id, 'id'), target: identifier(input.target, 'target'),
    expectedVersion: identifier(input.expectedVersion, 'expectedVersion'),
    expectedQuantity: own(input, 'expectedQuantity') ? nonnegative(input.expectedQuantity, 'expectedQuantity') : null,
    quantity: nonnegative(input.quantity, 'quantity'),
  });
}
function snapshot(value) {
  if (!plainObject(value) || !own(value, 'quantity') || !own(value, 'version')) {
    throw new TypeError('adapter read must return quantity and version');
  }
  return Object.freeze({ quantity: nonnegative(value.quantity, 'snapshot quantity'), version: identifier(value.version, 'snapshot version') });
}
function sameJob(a, b) { return Object.keys(a).every((key) => a[key] === b[key]); }
function intRange(value, name, minimum, maximum) {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new TypeError(`${name} must be an integer between ${minimum} and ${maximum}`);
  }
  return value;
}

/**
 * Serial, process-local queue. The caller-supplied adapter is responsible for
 * actually enforcing atomic compare-and-set across all clients.
 * No network, persistence, real marketplace adapter or credentials are provided.
 */
export class StockUpdateQueue {
  #adapter;
  #options;
  #tail = Promise.resolve();
  #records = new Map();
  #lastFinish = null;
  #nextAllowed = null;

  constructor(adapter, options = {}) {
    if (adapter === null || typeof adapter !== 'object' || typeof adapter.read !== 'function' || typeof adapter.compareAndSet !== 'function') {
      throw new TypeError('adapter.read and adapter.compareAndSet are required');
    }
    if (!plainObject(options)) throw new TypeError('options must be a plain object');
    const allowed = ['intervalMs', 'maxRetries', 'baseRetryDelayMs', 'maxRetryDelayMs', 'maxEntries', 'now', 'sleep', 'signal'];
    if (Reflect.ownKeys(options).some((key) => !allowed.includes(key))) throw new TypeError('unknown queue option');
    const {
      intervalMs = 500, maxRetries = 3, baseRetryDelayMs = 500, maxRetryDelayMs = 30_000,
      maxEntries = 10_000, now = () => performance.now(), sleep: delay = sleep, signal = undefined,
    } = options;
    intRange(intervalMs, 'intervalMs', 0, 3_600_000);
    intRange(maxRetries, 'maxRetries', 0, 10);
    intRange(baseRetryDelayMs, 'baseRetryDelayMs', 0, 3_600_000);
    intRange(maxRetryDelayMs, 'maxRetryDelayMs', baseRetryDelayMs, 3_600_000);
    intRange(maxEntries, 'maxEntries', 1, 1_000_000);
    if (typeof now !== 'function' || typeof delay !== 'function') throw new TypeError('now and sleep must be functions');
    if (signal !== undefined && !(signal instanceof AbortSignal)) throw new TypeError('signal must be an AbortSignal');
    this.#adapter = { read: adapter.read.bind(adapter), compareAndSet: adapter.compareAndSet.bind(adapter) };
    this.#options = { intervalMs, maxRetries, baseRetryDelayMs, maxRetryDelayMs, maxEntries, now, sleep: delay, signal };
  }

  /** Identical retries return the same promise, including after completion.
   * Reusing an ID for different input is rejected before any adapter call.
   */
  enqueue(input) {
    const job = normalizedJob(input);
    const existing = this.#records.get(job.id);
    if (existing) {
      if (!sameJob(job, existing.job)) throw new Error('idempotency key already used for a different job');
      return existing.promise;
    }
    if (this.#records.size >= this.#options.maxEntries) throw new Error('queue idempotency capacity reached');
    const promise = this.#tail.then(() => this.#run(job));
    this.#records.set(job.id, { job, promise });
    // An unexpected adapter/clock failure must not stop later jobs.
    this.#tail = promise.catch(() => undefined);
    return promise;
  }

  /** Resolves when all jobs accepted before this call settle. */
  async idle() { await this.#tail; }

  #timestamp() {
    const t = this.#options.now();
    if (typeof t !== 'number' || !Number.isFinite(t) || t < 0) throw new TypeError('clock must return a finite nonnegative timestamp');
    return t;
  }

  #checkAbort() {
    if (this.#options.signal?.aborted) throw new QueueAborted();
  }

  async #call(operation, attempts, stage) {
    const opts = this.#options;
    for (let retry = 0; ; retry += 1) {
      this.#checkAbort();
      // Preserve the last rate-limit cooldown across jobs, even if a job's own
      // retry budget was exhausted. A long provider delay blocks calls rather
      // than causing an early request or an unbounded wait.
      let current = this.#timestamp();
      if (this.#nextAllowed !== null && this.#nextAllowed - current > opts.maxRetryDelayMs) {
        throw new ExhaustedRateLimit();
      }
      const deadline = Math.max(current, this.#lastFinish === null ? 0 : this.#lastFinish + opts.intervalMs,
        this.#nextAllowed === null ? 0 : this.#nextAllowed);
      let waits = 0;
      while (current < deadline) {
        if (++waits > 10) throw new Error('delay did not advance clock');
        await opts.sleep(Math.ceil(deadline - current));
        this.#checkAbort();
        current = this.#timestamp();
      }
      this.#checkAbort();
      attempts[stage] += 1;
      try {
        return await operation();
      } catch (error) {
        if (!(error instanceof RateLimitError) || !Number.isSafeInteger(error.retryAfterMs) || error.retryAfterMs < 0) throw error;
        const backoff = Math.min(opts.maxRetryDelayMs, opts.baseRetryDelayMs * 2 ** retry);
        this.#nextAllowed = this.#timestamp() + Math.max(backoff, error.retryAfterMs);
        if (retry >= opts.maxRetries || error.retryAfterMs > opts.maxRetryDelayMs) {
          throw new ExhaustedRateLimit();
        }
      } finally {
        this.#lastFinish = this.#timestamp();
      }
    }
  }

  async #run(job) {
    const attempts = { read: 0, write: 0, verify: 0 };
    const finish = (status, code, details = {}) => Object.freeze({
      id: job.id, target: job.target, requestedQuantity: job.quantity, status, code,
      ...details, attempts: Object.freeze({ ...attempts }),
    });
    let before;
    try {
      before = snapshot(await this.#call(() => this.#adapter.read(job.target), attempts, 'read'));
    } catch (error) {
      return finish(error instanceof QueueAborted ? 'aborted' : 'failed', error instanceof QueueAborted ? 'aborted_before_read' : error instanceof ExhaustedRateLimit ? 'read_rate_limit_exhausted' : 'read_failed');
    }
    if (before.version !== job.expectedVersion || (job.expectedQuantity !== null && before.quantity !== job.expectedQuantity)) {
      return finish('conflict', 'stale_snapshot', { before });
    }
    if (before.quantity === job.quantity) return finish('unchanged', 'already_at_requested_quantity', { before, observed: before });
    let ack;
    try {
      ack = await this.#call(() => this.#adapter.compareAndSet(Object.freeze({
        target: job.target, expectedVersion: job.expectedVersion, expectedQuantity: before.quantity,
        quantity: job.quantity, idempotencyKey: job.id,
      })), attempts, 'write');
    } catch (error) {
      return finish(error instanceof QueueAborted ? 'aborted' : error instanceof ExhaustedRateLimit ? 'failed' : 'indeterminate',
        error instanceof QueueAborted ? 'aborted_before_write' : error instanceof ExhaustedRateLimit ? 'write_rate_limit_exhausted' : 'write_outcome_unknown', { before });
    }
    if (plainObject(ack) && ack.applied === false && ack.reason === 'conflict') {
      return finish('conflict', 'compare_and_set_conflict', { before });
    }
    let writtenVersion;
    try {
      if (!plainObject(ack) || ack.applied !== true) throw new TypeError('invalid write acknowledgement');
      writtenVersion = identifier(ack.version, 'written version');
      if (before.version === writtenVersion) throw new TypeError('write must advance version');
    } catch {
      return finish('indeterminate', 'invalid_write_acknowledgement', { before });
    }
    let observed;
    try {
      observed = snapshot(await this.#call(() => this.#adapter.read(job.target), attempts, 'verify'));
    } catch (error) {
      return finish('unverified', error instanceof QueueAborted ? 'aborted_before_verify' : error instanceof ExhaustedRateLimit ? 'verify_rate_limit_exhausted' : 'verify_read_failed', { before, writtenVersion });
    }
    if (observed.quantity !== job.quantity || observed.version !== writtenVersion) {
      return finish('unverified', 'read_back_mismatch', { before, writtenVersion, observed });
    }
    return finish('applied', 'verified', { before, writtenVersion, observed });
  }
}
