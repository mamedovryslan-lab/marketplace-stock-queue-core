import test from 'node:test';
import assert from 'node:assert/strict';
import { StockUpdateQueue, RateLimitError } from './index.js';

function clock() {
  let time = 0;
  const waits = [];
  return { waits, now: () => time, sleep: async (ms) => { waits.push(ms); time += ms; }, advance: (ms) => { time += ms; } };
}
const sample = { id: 'one', target: 'A', expectedVersion: 'a1', expectedQuantity: 5, quantity: 3 };
function fixture(overrides = {}, options = {}) {
  const time = clock();
  const state = new Map([['A', { quantity: 5, version: 'a1' }], ['B', { quantity: 9, version: 'b1' }]]);
  const calls = [];
  let version = 0;
  let active = 0;
  let maxActive = 0;
  const defaultRead = async (target) => ({ ...state.get(target) });
  const defaultWrite = async ({ target, expectedVersion, expectedQuantity, quantity }) => {
    const prior = state.get(target);
    if (prior.version !== expectedVersion || prior.quantity !== expectedQuantity) return { applied: false, reason: 'conflict' };
    const v = `written-${++version}`;
    state.set(target, { quantity, version: v });
    return { applied: true, version: v };
  };
  const context = { state, calls, defaultRead, defaultWrite, time };
  const wrapper = (kind, fn) => async (arg) => {
    calls.push({ kind, arg, at: time.now() });
    active += 1; maxActive = Math.max(maxActive, active);
    try { await Promise.resolve(); return await fn(arg, context); } finally { active -= 1; }
  };
  const queue = new StockUpdateQueue({ read: wrapper('read', overrides.read ?? defaultRead), compareAndSet: wrapper('write', overrides.write ?? defaultWrite) }, {
    intervalMs: 10, baseRetryDelayMs: 20, maxRetryDelayMs: 100, maxRetries: 2, now: time.now, sleep: time.sleep, ...options,
  });
  return { queue, state, calls, time, maxActive: () => maxActive };
}
const kinds = (f) => f.calls.map((c) => c.kind);

test('serial processing: no concurrent adapter operations, interval includes verification and next job', async () => {
  const f = fixture();
  const p = f.queue.enqueue(sample);
  const q = f.queue.enqueue({ id: 'two', target: 'B', expectedVersion: 'b1', quantity: 0 });
  const [a, b] = await Promise.all([p, q]);
  assert.equal(a.status, 'applied'); assert.equal(b.status, 'applied');
  assert.deepEqual(kinds(f), ['read', 'write', 'read', 'read', 'write', 'read']);
  assert.deepEqual(f.calls.map(c => c.at), [0, 10, 20, 30, 40, 50]);
  assert.equal(f.maxActive(), 1);
});
test('exact acknowledged version and quantity verified', async () => {
  const f = fixture(); const r = await f.queue.enqueue(sample);
  assert.equal(r.code, 'verified'); assert.deepEqual(r.before, { quantity: 5, version: 'a1' });
  assert.deepEqual(r.observed, { quantity: 3, version: r.writtenVersion });
  assert.deepEqual(r.attempts, { read: 1, write: 1, verify: 1 });
  assert.deepEqual(f.calls[1].arg, { target: 'A', expectedVersion: 'a1', expectedQuantity: 5, quantity: 3, idempotencyKey: 'one' });
});
test('duplicate before and after completion returns same promise, not another job', async () => {
  const f = fixture(); const a = f.queue.enqueue(sample); const b = f.queue.enqueue({ ...sample });
  assert.equal(a, b); const r = await a; assert.equal(a, f.queue.enqueue({ ...sample }));
  assert.equal(r, await b); assert.equal(f.calls.length, 3);
});
test('same key with different intended quantity or target fails before any additional call', async () => {
  const f = fixture(); const task = f.queue.enqueue(sample);
  assert.throws(() => f.queue.enqueue({ ...sample, quantity: 4 }), /idempotency key/);
  assert.throws(() => f.queue.enqueue({ ...sample, target: 'B' }), /idempotency key/);
  await task; assert.equal(f.calls.length, 3);
});
test('enqueue snapshots caller input', async () => {
  const f = fixture(); const job = { ...sample }; const p = f.queue.enqueue(job); job.quantity = 100;
  assert.equal((await p).requestedQuantity, 3); assert.equal(f.state.get('A').quantity, 3);
});
test('stale version fails without a write even when desired already matches', async () => {
  const f = fixture(); const r = await f.queue.enqueue({ ...sample, expectedVersion: 'old', quantity: 5 });
  assert.equal(r.status, 'conflict'); assert.equal(r.code, 'stale_snapshot'); assert.deepEqual(kinds(f), ['read']);
});
test('expected quantity mismatch fails without write', async () => {
  const f = fixture(); const r = await f.queue.enqueue({ ...sample, expectedQuantity: 4 });
  assert.equal(r.status, 'conflict'); assert.deepEqual(kinds(f), ['read']);
});
test('compare-and-set rejects race after read, preserving external update', async () => {
  const f = fixture({ write: (arg, ctx) => { ctx.state.set('A', { quantity: 7, version: 'external' }); return ctx.defaultWrite(arg); } });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'compare_and_set_conflict');
  assert.deepEqual(f.state.get('A'), { quantity: 7, version: 'external' }); assert.equal(r.attempts.verify, 0);
});
test('two queued requests using the same previous version cannot silently overwrite', async () => {
  const f = fixture(); const [first, second] = await Promise.all([f.queue.enqueue(sample), f.queue.enqueue({ ...sample, id: 'second', quantity: 4 })]);
  assert.equal(first.status, 'applied'); assert.equal(second.status, 'conflict'); assert.equal(f.state.get('A').quantity, 3);
});
test('no-op with matched version returns unchanged and does not write', async () => {
  const f = fixture(); const r = await f.queue.enqueue({ ...sample, quantity: 5 });
  assert.equal(r.code, 'already_at_requested_quantity'); assert.deepEqual(kinds(f), ['read']);
});
test('pre-effect write rate limit retries with same identifier, honoring Retry-After', async () => {
  let first = true; const f = fixture({ write: (arg, ctx) => { if (first) { first = false; throw new RateLimitError(75); } return ctx.defaultWrite(arg); } });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'verified'); assert.deepEqual(r.attempts, { read: 1, write: 2, verify: 1 });
  assert.deepEqual(f.calls.map(c => c.at), [0, 10, 85, 95]); assert.equal(f.calls[1].arg.idempotencyKey, f.calls[2].arg.idempotencyKey);
});
test('exponential retry bounded by count, no repeated write after exhaustion', async () => {
  const f = fixture({ write: () => { throw new RateLimitError(0); } });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'write_rate_limit_exhausted'); assert.equal(r.attempts.write, 3);
  assert.deepEqual(f.calls.map(c => c.at), [0, 10, 30, 70]);
});
test('maxRetries zero makes one call', async () => {
  const f = fixture({ read: () => { throw new RateLimitError(1); } }, { maxRetries: 0 });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'read_rate_limit_exhausted'); assert.equal(r.attempts.read, 1);
});
test('oversized Retry-After blocks subsequent jobs until provider delay expires, without sleeping unbounded', async () => {
  let first = true;
  const f = fixture({ read: (arg, ctx) => { if (first) { first = false; throw new RateLimitError(500); } return ctx.defaultRead(arg); } });
  const a = await f.queue.enqueue(sample); const b = await f.queue.enqueue({ id: 'two', target: 'B', expectedVersion: 'b1', quantity: 8 });
  assert.equal(a.code, 'read_rate_limit_exhausted'); assert.equal(b.code, 'read_rate_limit_exhausted'); assert.equal(b.attempts.read, 0);
  assert.deepEqual(f.time.waits, []); assert.equal(f.calls.length, 1);
  f.time.advance(500);
  const c = await f.queue.enqueue({ ...sample, id: 'three' }); assert.equal(c.status, 'applied');
});
test('verification read rate limit retries only read, not write', async () => {
  let reads = 0; const f = fixture({ read: (target, ctx) => { if (++reads === 2) throw new RateLimitError(30); return ctx.defaultRead(target); } });
  const r = await f.queue.enqueue(sample); assert.equal(r.status, 'applied'); assert.deepEqual(r.attempts, { read: 1, write: 1, verify: 2 });
  assert.deepEqual(kinds(f), ['read', 'write', 'read', 'read']);
});
test('verification rate limit exhaustion yields unverified, does not reissue write', async () => {
  let reads = 0; const f = fixture({ read: (target, ctx) => { if (++reads > 1) throw new RateLimitError(5); return ctx.defaultRead(target); } });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'verify_rate_limit_exhausted'); assert.equal(r.status, 'unverified'); assert.equal(r.attempts.write, 1);
});
test('ordinary timeout after potential commit is indeterminate and never retried', async () => {
  const f = fixture({ write: async (arg, ctx) => { await ctx.defaultWrite(arg); throw new Error('timeout'); } });
  const r = await f.queue.enqueue(sample); assert.equal(r.status, 'indeterminate'); assert.equal(r.attempts.write, 1);
  assert.equal(r.attempts.verify, 0); assert.equal(f.state.get('A').quantity, 3); assert.equal(r, await f.queue.enqueue(sample));
});
test('wrong quantity in read-back is not applied', async () => {
  let reads = 0; const f = fixture({ read: async (target, ctx) => { const s = await ctx.defaultRead(target); return ++reads === 2 ? { ...s, quantity: 2 } : s; } });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'read_back_mismatch'); assert.equal(r.status, 'unverified');
});
test('same quantity but changed version in read-back is not applied', async () => {
  let reads = 0; const f = fixture({ read: async (target, ctx) => { const s = await ctx.defaultRead(target); return ++reads === 2 ? { ...s, version: 'external' } : s; } });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'read_back_mismatch'); assert.equal(r.attempts.write, 1);
});
test('malformed read and malformed write ACK are distinct and never retried', async () => {
  const f = fixture({ read: () => ({ quantity: -1 }) }); const r = await f.queue.enqueue(sample);
  assert.equal(r.code, 'read_failed'); assert.deepEqual(kinds(f), ['read']);
  const g = fixture({ write: () => ({ applied: true, version: 'a1' }) });
  assert.equal((await g.queue.enqueue(sample)).code, 'invalid_write_acknowledgement'); assert.deepEqual(kinds(g), ['read', 'write']);
});
test('failed verification is explicit and later jobs continue', async () => {
  let reads = 0; const f = fixture({ read: (target, ctx) => { if (++reads === 2) throw new Error('unknown read'); return ctx.defaultRead(target); } });
  const [a, b] = await Promise.all([f.queue.enqueue(sample), f.queue.enqueue({ id: 'two', target: 'B', expectedVersion: 'b1', quantity: 1 })]);
  assert.equal(a.code, 'verify_read_failed'); assert.equal(a.status, 'unverified'); assert.equal(b.status, 'applied');
});
test('abort before enqueue prevents all calls', async () => {
  const abort = new AbortController(); abort.abort(); const f = fixture({}, { signal: abort.signal });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'aborted_before_read'); assert.deepEqual(kinds(f), []);
});
test('abort during read stops before CAS and prevents pending jobs', async () => {
  const abort = new AbortController();
  const f = fixture({ read: (target, ctx) => { abort.abort(); return ctx.defaultRead(target); } }, { signal: abort.signal });
  const [a, b] = await Promise.all([f.queue.enqueue(sample), f.queue.enqueue({ id: 'two', target: 'B', expectedVersion: 'b1', quantity: 1 })]);
  assert.equal(a.code, 'aborted_before_write'); assert.equal(b.code, 'aborted_before_read'); assert.deepEqual(kinds(f), ['read']);
});
test('abort after successful CAS reports unverified and stops additional calls', async () => {
  const abort = new AbortController(); const f = fixture({ write: async (arg, ctx) => { const ack = await ctx.defaultWrite(arg); abort.abort(); return ack; } }, { signal: abort.signal });
  const r = await f.queue.enqueue(sample); assert.equal(r.code, 'aborted_before_verify'); assert.equal(r.status, 'unverified'); assert.deepEqual(kinds(f), ['read', 'write']);
});
test('capacity explicitly fails new IDs but retains dedup result', async () => {
  const f = fixture({}, { maxEntries: 1 }); const p = f.queue.enqueue(sample);
  assert.throws(() => f.queue.enqueue({ ...sample, id: 'two' }), /capacity/); assert.equal(f.queue.enqueue(sample), p); await p;
});
test('job and option validation rejects invalid numbers and incorrect fields before adapter calls', () => {
  const f = fixture();
  for (const invalid of [-1, 0.1, Infinity, NaN, Number.MAX_SAFE_INTEGER + 1, '4']) assert.throws(() => f.queue.enqueue({ ...sample, quantity: invalid }), TypeError);
  assert.throws(() => f.queue.enqueue({ ...sample, id: '' }), TypeError);
  assert.throws(() => f.queue.enqueue({ ...sample, expectedQuantity: null }), TypeError);
  assert.throws(() => f.queue.enqueue({ ...sample, account: 'not-allowed' }), TypeError);
  assert.throws(() => fixture({}, { maxRetries: 100 }), TypeError);
  assert.throws(() => new RateLimitError(-1), TypeError); assert.equal(f.calls.length, 0);
});
test('results, snapshots and attempt counts are immutable', async () => {
  const f = fixture(); const r = await f.queue.enqueue(sample);
  assert.ok(Object.isFrozen(r)); assert.ok(Object.isFrozen(r.before)); assert.ok(Object.isFrozen(r.observed)); assert.ok(Object.isFrozen(r.attempts));
});
test('idle waits for already accepted jobs', async () => {
  const f = fixture(); const p = f.queue.enqueue(sample); await f.queue.idle(); assert.equal((await p).status, 'applied'); assert.equal(f.calls.length, 3);
});
