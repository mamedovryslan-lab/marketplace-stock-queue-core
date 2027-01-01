# Marketplace Stock Queue Core

[Русская документация](README.ru.md)

A small dependency-free Node.js ES module for **serialized, reviewable updates of inventory quantities**. It separates queue mechanics from provider-specific code. This is an independently written initial public pre-release, tested only with synthetic in-memory fixtures. There is no marketplace SDK, live integration, network handler, account identifier, database, or credential in this project. The queue is useful for inventory workflows in which stale concurrent edits and an ambiguous write must not become silent overwrites.

## Run locally

Requires Node.js 20+. There is no install or dependency download step.

```sh
npm test
npm run demo
```

The demonstration uses synthetic targets `demo-a` and `demo-b`. It verifies one successful update after a temporary rate limit, coalesces an identical duplicate, detects a stale expected version, and reports a verified no-op without writing. It does not change any real inventory.

## Interface

```js
import { StockUpdateQueue, RateLimitError } from './index.js';

// Adapter pseudocode: provide your own implementation and authorization.
// It must enforce atomic compare-and-set on the source of truth.
const queue = new StockUpdateQueue(adapter, {
  intervalMs: 500,           // minimum delay after each adapter call finishes
  maxRetries: 3,             // per stage, at most 4 attempts including first
  baseRetryDelayMs: 500,
  maxRetryDelayMs: 30_000,
  maxEntries: 10_000,        // capacity for accepted IDs in this instance
  signal: abortController.signal, // optional AbortSignal
});
const result = await queue.enqueue({
  id: 'synthetic-job-1',
  target: 'synthetic-item-1',
  expectedVersion: 'synthetic-version-1',
  expectedQuantity: 8,       // optional additional optimistic-lock check
  quantity: 6,
});
await queue.idle();          // waits for work accepted before this call
```

See the complete runnable offline [demo](demo.js). `id`, `target`, and version strings must be nonempty (max 512 characters, no surrounding whitespace); quantities must be nonnegative safe integers. Invalid input, reused IDs for different payloads, and exhausted idempotency capacity throw before a new job is accepted. `enqueue` captures a copy of the input; concurrent calls for the same ID and exact normalized payload return the original promise, even after it settles. A different payload under the same ID is an explicit error. Accepted jobs complete in queue order. The queue pauses after **every** adapter operation, not just between jobs; its default delay is 500 ms. Custom `now` and `sleep` options exist for deterministic testing, and must provide a monotonic millisecond clock and a delay that advances it.

### Adapter responsibilities (mandatory)

- `read(target)` returns `{ quantity, version }` from the source of truth for the requested item. Every quantity-changing operation must advance the version to a unique, never-reused token (including an external writer). A stale/cached read is not proof of verification.
- `compareAndSet({ target, expectedVersion, expectedQuantity, quantity, idempotencyKey })` must atomically match both expected fields before writing the absolute `quantity`; the queue's initial read is **not** a substitute for this server-side/storage-level CAS. Valid acknowledgements are `{ applied: true, version: '<new-version>' }` or `{ applied: false, reason: 'conflict' }`. The new version must be different from the previous one. If another client edits between read and write, the adapter must refuse rather than overwrite.
- The adapter may throw `new RateLimitError(retryAfterMs)` **only** when it knows the operation did not apply any change. An unknown write outcome (e.g. timeout or lost acknowledgement) must be an ordinary error. Where a backend supports idempotency, it should atomically associate the same key with the exact request and result. The queue supplies that key consistently but cannot enforce backend behavior.
- Ensure appropriate authorization, request timeouts, correct item mapping, storage/transport limits, and provider-specific contracts in your adapter. A permanently unresolved adapter promise prevents the queue from advancing. This module never implements or invokes a real provider by itself.

### Results

`enqueue` resolves an immutable result with the job ID, target, requested quantity, status, code, and counts of actual `read`, `write`, and `verify` calls. Snapshot/version metadata is present when available. Expected failures are explicit, not marked successful:

| Status | Meaning |
| --- | --- |
| `applied` | CAS acknowledged and read-back matched **both** desired quantity and the acknowledged write version. |
| `unchanged` | Initial fresh snapshot matched expected version/check and was already at desired quantity. No write performed. |
| `conflict` | Stale initial snapshot or adapter's atomic CAS refused. No write by this job. |
| `failed` | Initial read failed or known-no-effect rate limits prevented a read/write; no confirmed mutation. |
| `indeterminate` | Write may have taken effect, but no valid acknowledgement was obtained. No automatic replay. |
| `unverified` | Write acknowledgement obtained; read-back could not confirm the same version and quantity. No automatic replay. |
| `aborted` | Cancellation before read or before any further write attempt known not to have changed state. |

`code` describes the specific branch (`verified`, `already_at_requested_quantity`, `stale_snapshot`, `compare_and_set_conflict`, `read_failed`, `read_rate_limit_exhausted`, `write_rate_limit_exhausted`, `write_outcome_unknown`, `invalid_write_acknowledgement`, `verify_read_failed`, `verify_rate_limit_exhausted`, `read_back_mismatch`, `aborted_before_read`, `aborted_before_write`, `aborted_before_verify`). Error text from the adapter is not copied into results. `before` and `observed` contain only quantities and version tokens. An `indeterminate` or `unverified` result requires reconciliation against the source of truth **before** authorizing a new job; use a new version check and an explicit new identifier only after that decision. Re-enqueueing the same identifier only returns the original result.

### Retry, cancellation, and limits

- Known-no-effect rate limits are retried with bounded exponential delay, honoring the adapter-specified minimum Retry-After. The total is bounded in *attempt count* (default 4 per stage) and scheduled retry delay, not wall-clock elapsed time of the adapter calls. `retryAfterMs` must already be a nonnegative safe integer in milliseconds; parse provider headers in the adapter itself, if applicable. When Retry-After exceeds the delay budget, the job stops instead of making an early call. A queue-wide cooldown remains in this instance; subsequent jobs cannot initiate adapter calls early. Jobs that are blocked for longer than the configured maximum delay return a rate-limit failure without making a call. At/below that budget they wait before starting. The queue does not provide persisted global throttling.
- The optional queue-wide `AbortSignal` prevents new calls after a cancellation is observed. It does not cancel an in-flight adapter call or instantly interrupt an already-started delay; cancellation is checked before work and after each wait. If cancellation happens after acknowledgement, an unperformed verification is `unverified`, not `aborted`/`applied`. If cancellation happens during an in-flight ordinary failed write, the status remains `indeterminate`.
- Idempotency, timing and serialization are **process- and instance-local**. No persistence, cross-process locks, distributed ordering, or exactly-once effect is promised. The caller must enforce those properties through an atomic CAS adapter and, where needed, a durable operation journal/keys. Restarting or replacing the queue forgets accepted IDs and cooldown state; never use that as a reason to bypass provider rate limits or replay ambiguous writes.
- This project accepts absolute nonnegative quantities, not increments; inventory rules, multiple marketplaces, APIs, credentials, actual stock calculations, bulk-account workflows, reporting, and production deployments are outside scope. Do not rely on this preview for live inventory without authorization, integration tests, independent source-of-truth verification, monitoring, and an adequate recovery procedure.
- Use synthetic identifiers and quantities in public bug reports; never upload account information, transaction logs, production snapshots, or secrets.

## License status

Released under the MIT license. See [LICENSE](LICENSE). Version 0.1.0 is a non-production-ready public preview; it is not published to npm.
