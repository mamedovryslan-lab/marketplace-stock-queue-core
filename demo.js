import { StockUpdateQueue, RateLimitError } from './index.js';

// Entirely synthetic in-memory records, no real marketplace or network.
const stock = new Map([
  ['demo-a', { quantity: 8, version: 'a1' }],
  ['demo-b', { quantity: 4, version: 'b1' }],
]);
let temporaryLimit = true;
const adapter = {
  async read(target) { return { ...stock.get(target) }; },
  async compareAndSet({ target, expectedVersion, expectedQuantity, quantity }) {
    if (temporaryLimit) { temporaryLimit = false; throw new RateLimitError(5); }
    const previous = stock.get(target);
    if (previous.version !== expectedVersion || previous.quantity !== expectedQuantity) return { applied: false, reason: 'conflict' };
    const version = `${previous.version}-next`;
    stock.set(target, { quantity, version });
    return { applied: true, version };
  },
};
const queue = new StockUpdateQueue(adapter, { intervalMs: 5, baseRetryDelayMs: 5 });
const job = { id: 'demo-job-1', target: 'demo-a', expectedVersion: 'a1', expectedQuantity: 8, quantity: 6 };
const first = queue.enqueue(job);
const duplicate = queue.enqueue({ ...job });
const stale = queue.enqueue({ id: 'demo-job-2', target: 'demo-b', expectedVersion: 'b0', quantity: 2 });
const unchanged = queue.enqueue({ id: 'demo-job-3', target: 'demo-b', expectedVersion: 'b1', quantity: 4 });
const [a, b, c] = await Promise.all([first, stale, unchanged]);
console.log(JSON.stringify({ duplicateSharesPromise: first === duplicate, results: [a, b, c], finalSyntheticStock: Object.fromEntries(stock) }, null, 2));
