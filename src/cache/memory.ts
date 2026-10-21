/**
 * LRU + TTL memory cache implementing the CacheStore port. Ships so the
 * pipeline has a real consumer-side cache out of the box (swap in Redis or
 * anything else with the same shape in production).
 *
 * Built by Retsumdk.
 */

import type { CacheEntry, CacheStats, CacheStore } from "../types.js";

export interface MemoryCacheOptions {
  /** Maximum entries before the least-recently-used is evicted. */
  capacity: number;
  /** Injectable clock for deterministic TTL behavior. */
  now?: () => number;
}

export class MemoryCache implements CacheStore {
  private readonly capacity: number;
  private readonly now: () => number;
  private readonly entries = new Map<string, CacheEntry>();
  private hits = 0;
  private misses = 0;
  private sets = 0;
  private evictions = 0;

  constructor(opts: MemoryCacheOptions) {
    if (!Number.isInteger(opts.capacity) || opts.capacity < 1) {
      throw new RangeError("capacity must be a positive integer");
    }
    this.capacity = opts.capacity;
    this.now = opts.now ?? (() => Date.now());
  }

  get(key: string): CacheEntry | undefined {
    const entry = this.entries.get(key);
    if (!entry) {
      this.misses++;
      return undefined;
    }
    if (entry.expiresAt !== undefined && entry.expiresAt <= this.now()) {
      this.entries.delete(key);
      this.misses++;
      return undefined;
    }
    // Refresh recency for LRU.
    this.entries.delete(key);
    this.entries.set(key, entry);
    this.hits++;
    return entry;
  }

  set(key: string, value: string, opts?: { ttlMs?: number }): void {
    const now = this.now();
    const entry: CacheEntry = { value, storedAt: now };
    if (opts?.ttlMs !== undefined) entry.expiresAt = now + opts.ttlMs;
    if (!this.entries.has(key) && this.entries.size >= this.capacity) {
      this.evictLru();
    }
    this.entries.delete(key);
    this.entries.set(key, entry);
    this.sets++;
  }

  delete(key: string): void {
    this.entries.delete(key);
  }

  has(key: string): boolean {
    const entry = this.entries.get(key);
    if (!entry) return false;
    if (entry.expiresAt !== undefined && entry.expiresAt <= this.now()) {
      this.entries.delete(key);
      return false;
    }
    return true;
  }

  size(): number {
    return this.entries.size;
  }

  stats(): CacheStats {
    return {
      hits: this.hits,
      misses: this.misses,
      sets: this.sets,
      evictions: this.evictions,
      size: this.entries.size,
    };
  }

  private evictLru(): void {
    // Map iteration is insertion order — the first key is the LRU end.
    for (const key of this.entries.keys()) {
      this.entries.delete(key);
      this.evictions++;
      return;
    }
  }
}
