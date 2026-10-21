/**
 * Deterministic end-to-end demonstration: synthetic skewed traffic lands in
 * an in-memory log, the warmer studies a window and pre-loads the hot keys,
 * then the same traffic window is replayed against a cold cache and the
 * warmed cache. The report proves the warm cache absorbs reads the cold
 * cache misses, and the fixed seed makes the output byte-identical across
 * runs (the CI workflow diffs two runs for exactly this reason).
 *
 * Built by Retsumdk.
 */

import { MemoryCache } from "./cache/memory.js";
import { mulberry32 } from "./hash.js";
import { InMemoryKafkaLog } from "./log.js";
import { CacheWarmer } from "./warmer.js";
import { cacheKey, DEFAULT_CONFIG } from "./types.js";
import type { PredictStrategy } from "./types.js";

export interface DemoOptions {
  seed?: number;
  strategy?: PredictStrategy;
  topKPerPartition?: number;
  messageCount?: number;
  windowSize?: number;
  keyspaceSize?: number;
  replayPerPartition?: number;
}

export interface DemoReport {
  seed: number;
  strategy: PredictStrategy;
  messages: number;
  keyspaceSize: number;
  topKPerPartition: number;
  uniqueKeysTracked: number;
  keysWarmed: number;
  coldHits: number;
  coldMisses: number;
  coldHitRate: number;
  warmedHits: number;
  warmedMisses: number;
  warmedHitRate: number;
  improvementPct: number;
}

/** Power-law skewed key index in [0, size) — heavy hitters at low indices. */
function skewedIndex(size: number, skew: number, rand: () => number): number {
  return Math.min(size - 1, Math.floor(size * Math.pow(rand(), skew)));
}

function replayWindow(
  log: InMemoryKafkaLog,
  topic: string,
  partitionCount: number,
  perPartition: number,
  cache: MemoryCache,
): { hits: number; misses: number } {
  let hits = 0;
  let misses = 0;
  for (let partition = 0; partition < partitionCount; partition++) {
    const watermark = log.highWatermark(topic, partition);
    if (watermark === 0) continue;
    const start = Math.max(0, watermark - perPartition);
    const window = log.fetch(topic, partition, {
      fromOffsetExclusive: start - 1,
      limit: perPartition,
    });
    for (const message of window) {
      if (message.key === null) continue;
      const entry = cache.get(cacheKey(topic, partition, message.key));
      if (entry === undefined) misses++;
      else hits++;
    }
  }
  return { hits, misses };
}

export async function runDemo(opts: DemoOptions = {}): Promise<DemoReport> {
  const seed = opts.seed ?? 20260719;
  const strategy: PredictStrategy = opts.strategy ?? DEFAULT_CONFIG.strategy;
  const topKPerPartition = opts.topKPerPartition ?? DEFAULT_CONFIG.topKPerPartition;
  const messageCount = opts.messageCount ?? 4_000;
  const windowSize = opts.windowSize ?? 2_000;
  const keyspaceSize = opts.keyspaceSize ?? 400;
  const replayPerPartition = opts.replayPerPartition ?? 125;
  const topic = "events";
  const partitionCount = 4;

  const rand = mulberry32(seed);
  const messages: string[] = [];
  for (let i = 0; i < messageCount; i++) {
    const n = skewedIndex(keyspaceSize, 1.3, rand) + 1;
    messages.push(`key-${n}`);
  }

  // Phase 1 — synthetic traffic lands on the broker, keyed and hash-routed.
  const log = new InMemoryKafkaLog({ partitionCount });
  messages.forEach((key, i) => {
    log.produce(topic, key, JSON.stringify({ k: key, payload: "v".repeat(24) }), i);
  });

  const makeBackingStore = (): Map<string, string> => {
    const store = new Map<string, string>();
    for (const key of messages) {
      if (!store.has(key)) store.set(key, JSON.stringify({ k: key, payload: "v".repeat(24) }));
    }
    return store;
  };

  // Phase 2 — cold replay: an empty consumer cache misses everything.
  const coldCache = new MemoryCache({ capacity: 1_000, now: () => 0 });
  const cold = replayWindow(log, topic, partitionCount, replayPerPartition, coldCache);

  // Phase 3 — the warmer studies recent traffic and pre-loads hot keys.
  const backing = makeBackingStore();
  const warmedCache = new MemoryCache({ capacity: 1_000, now: () => 0 });
  const warmer = new CacheWarmer({
    source: log,
    cache: warmedCache,
    loader: async (keys) => {
      const out = new Map<string, string | null>();
      for (const key of keys) out.set(key, backing.get(key) ?? null);
      return out;
    },
    config: {
      ...DEFAULT_CONFIG,
      topic,
      strategy,
      topKPerPartition,
      windowSize,
      ttlMs: 60_000_000,
    },
    now: () => messageCount,
  });
  const report = await warmer.runCycle();

  // Phase 4 — the same window is replayed against the warmed cache.
  const warmed = replayWindow(log, topic, partitionCount, replayPerPartition, warmedCache);

  const coldTotal = cold.hits + cold.misses;
  const warmedTotal = warmed.hits + warmed.misses;
  const coldHitRate = coldTotal > 0 ? cold.hits / coldTotal : 0;
  const warmedHitRate = warmedTotal > 0 ? warmed.hits / warmedTotal : 0;

  return {
    seed,
    strategy,
    messages: messageCount,
    keyspaceSize,
    topKPerPartition,
    uniqueKeysTracked: report.uniqueKeys,
    keysWarmed: report.keysWarmed,
    coldHits: cold.hits,
    coldMisses: cold.misses,
    coldHitRate,
    warmedHits: warmed.hits,
    warmedMisses: warmed.misses,
    warmedHitRate,
    improvementPct: (warmedHitRate - coldHitRate) * 100,
  };
}
