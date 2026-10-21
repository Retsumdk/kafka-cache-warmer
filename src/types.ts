/**
 * Core contracts for the cache warmer. Every boundary is an injectable port:
 * KafkaSource (where messages come from), BackingLoader (where values live),
 * CacheStore (where warmed values go). The shipped in-memory implementations
 * are for tests and local runs — production adapters implement the same
 * three interfaces.
 *
 * Built by Retsumdk.
 */

export const VERSION = "1.0.0";

export interface KafkaMessage {
  topic: string;
  partition: number;
  offset: number;
  key: string | null;
  value: string;
  timestamp: number;
}

/** Port over a Kafka-like source: partition listing + bounded fetch. */
export interface KafkaSource {
  partitions(topic: string): number[] | Promise<number[]>;
  fetch(
    topic: string,
    partition: number,
    opts: { fromOffsetExclusive: number; limit: number },
  ): KafkaMessage[] | Promise<KafkaMessage[]>;
}

/** Result of a batched load: merged values plus batch-failure accounting. */
export interface BatchedLoadResult {
  values: Map<string, string | null>;
  failedBatches: number;
  firstError?: unknown;
}

/** Loads values for keys from the backing store (null = missing). */
export type BackingLoader = (keys: string[]) => Promise<Map<string, string | null>>;

export interface CacheEntry {
  value: string;
  storedAt: number;
  expiresAt?: number;
}

export interface CacheStats {
  hits: number;
  misses: number;
  sets: number;
  evictions: number;
  size: number;
}

export interface CacheStore {
  get(key: string): CacheEntry | undefined;
  set(key: string, value: string, opts?: { ttlMs?: number }): void;
  delete(key: string): void;
  has(key: string): boolean;
  size(): number;
  stats(): CacheStats;
}

export type PredictStrategy = "frequency" | "recency" | "hybrid";

export type ErrorPolicy = "continue" | "abort";

export interface WarmerConfig {
  topic: string;
  strategy: PredictStrategy;
  /** Keys kept per partition in the plan. */
  topKPerPartition: number;
  /** Global cap on keys loaded per cycle. */
  maxKeys: number;
  /** Keys with fewer touches than this are never planned. */
  minTouches: number;
  /** Recency half-life for the decayed hybrid score. */
  halfLifeMs: number;
  /** TTL applied to entries written into the cache. */
  ttlMs: number;
  /** Messages fetched per partition per cycle. */
  windowSize: number;
  maxBatchSize: number;
  concurrency: number;
  onError: ErrorPolicy;
  /** Plan and rank without loading values or filling the cache. */
  dryRun: boolean;
}

export const DEFAULT_CONFIG: WarmerConfig = {
  topic: "events",
  strategy: "hybrid",
  topKPerPartition: 40,
  maxKeys: 400,
  minTouches: 2,
  halfLifeMs: 60_000,
  ttlMs: 3_600_000,
  windowSize: 2_000,
  maxBatchSize: 64,
  concurrency: 4,
  onError: "continue",
  dryRun: false,
};

export interface KeyScore {
  key: string;
  partition: number;
  score: number;
  touches: number;
  lastTouchAt: number;
}

export interface PartitionPlan {
  partition: number;
  keys: KeyScore[];
}

export interface WarmPlan {
  topic: string;
  strategy: PredictStrategy;
  computedAt: number;
  uniqueKeys: number;
  totalTouches: number;
  partitions: PartitionPlan[];
}

export interface WarmCycleReport {
  cycle: number;
  topic: string;
  strategy: PredictStrategy;
  messagesConsumed: number;
  uniqueKeys: number;
  keysPlanned: number;
  keysWarmed: number;
  keysMissing: number;
  loadFailures: number;
  dryRun: boolean;
  elapsedMs: number;
}

export interface WarmerSnapshot {
  cycles: number;
  messagesConsumed: number;
  uniqueKeys: number;
  keysWarmedTotal: number;
  loadFailuresTotal: number;
  cache: CacheStats;
}

/** Deterministic composite key a warmed value lives under. */
export function cacheKey(topic: string, partition: number, key: string): string {
  return `${topic}::${partition}::${key}`;
}
