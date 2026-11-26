/**
 * Lightweight isolate-local token bucket rate limiter.
 * Bounded map size prevents unbounded memory growth under DDoS/scanning.
 */
interface Bucket {
  tokens: number;
  lastRefill: number;
}

export class RateLimiter {
  private buckets = new Map<string, Bucket>();
  private readonly maxEntries: number;

  constructor(maxEntries = 512) {
    this.maxEntries = maxEntries;
  }

  allow(key: string, capacity: number, refillPerSec: number, now = Date.now()): boolean {
    let b = this.buckets.get(key);
    if (!b) {
      if (this.buckets.size >= this.maxEntries) {
        // Evict oldest entry (Map preserves insertion order)
        const firstKey = this.buckets.keys().next().value;
        if (firstKey !== undefined) this.buckets.delete(firstKey);
      }
      b = { tokens: capacity - 1, lastRefill: now };
      this.buckets.set(key, b);
      return true;
    }

    const elapsedSec = Math.max(0, (now - b.lastRefill) / 1000);
    b.tokens = Math.min(capacity, b.tokens + elapsedSec * refillPerSec);
    b.lastRefill = now;

    if (b.tokens < 1) return false;
    b.tokens -= 1;
    return true;
  }
}

export const adminLimiter = new RateLimiter(256);
export const sessionLimiter = new RateLimiter(512);
