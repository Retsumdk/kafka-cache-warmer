import { describe, expect, test } from "bun:test";
import { MemoryCache } from "../src/cache/memory.js";
import { InMemoryKafkaLog } from "../src/log.js";
import { CacheWarmer } from "../src/warmer.js";
import { cacheKey, DEFAULT_CONFIG } from "../src/types.js";
import type { WarmerConfig } from "../src/types.js";

function buildLog(): { log: InMemoryKafkaLog; store: Map<string, string> } {
  const log = new InMemoryKafkaLog({ partitionCount: 2 });
  const store = new Map<string, string>();
  for (let i = 0; i < 100; i++) {
    const key = `k${i % 10}`;
    const value = `v${i}`;
    log.produce("events", key, value, i);
    if (!store.has(key)) store.set(key, value);
  }
  return { log, store };
}

function config(over: Partial<WarmerConfig> = {}): WarmerConfig {
  return { ...DEFAULT_CONFIG, topic: "events", ...over };
}

describe("CacheWarmer", () => {
  test("end-to-end: hot keys land in the cache under composite keys", async () => {
    const { log, store } = buildLog();
    const cache = new MemoryCache({ capacity: 1_000 });
    const warmer = new CacheWarmer({
      source: log,
      cache,
      loader: async (keys) => new Map(keys.map((k) => [k, store.get(k) ?? null])),
      config: config({ topKPerPartition: 5 }),
    });
    const report = await warmer.runCycle();
    expect(report.cycle).toBe(1);
    expect(report.topic).toBe("events");
    expect(report.messagesConsumed).toBe(100);
    expect(report.keysPlanned).toBe(report.keysWarmed + report.keysMissing);
    expect(report.keysWarmed).toBeGreaterThan(0);
    expect(report.loadFailures).toBe(0);
    // Whatever was planned for partition p exists under the composite key.
    for (const p of warmer.plan!.partitions) {
      for (const k of p.keys) {
        expect(cache.get(cacheKey("events", p.partition, k.key))?.value).toBe(store.get(k.key));
      }
    }
  });

  test("a second cycle consumes only new messages", async () => {
    const { log, store } = buildLog();
    const cache = new MemoryCache({ capacity: 1_000 });
    const warmer = new CacheWarmer({
      source: log,
      cache,
      loader: async (keys) => new Map(keys.map((k) => [k, store.get(k) ?? null])),
      config: config({ windowSize: 30 }),
    });
    const first = await warmer.runCycle();
    expect(first.messagesConsumed).toBe(60); // window 30 * 2 partitions
    for (let i = 100; i < 110; i++) log.produce("events", `k${i % 10}`, `v${i}`, i);
    const second = await warmer.runCycle();
    expect(second.messagesConsumed).toBe(10);
  });

  test("maxKeys caps the global load list", async () => {
    const { log, store } = buildLog();
    const loadedKeys: string[] = [];
    const warmer = new CacheWarmer({
      source: log,
      cache: new MemoryCache({ capacity: 1_000 }),
      loader: async (keys) => {
        loadedKeys.push(...keys);
        return new Map(keys.map((k) => [k, store.get(k) ?? null]));
      },
      config: config({ topKPerPartition: 10, maxKeys: 6 }),
    });
    const report = await warmer.runCycle();
    expect(report.keysPlanned).toBe(6);
    expect(loadedKeys.length).toBe(6);
  });

  test("dry-run plans without loading or filling the cache", async () => {
    const { log } = buildLog();
    const cache = new MemoryCache({ capacity: 1_000 });
    const warmer = new CacheWarmer({
      source: log,
      cache,
      config: config({ dryRun: true }),
    });
    const report = await warmer.runCycle();
    expect(report.dryRun).toBe(true);
    expect(report.keysPlanned).toBeGreaterThan(0);
    expect(report.keysWarmed).toBe(0);
    expect(cache.size()).toBe(0);
    expect(warmer.plan).toBeDefined();
  });

  test("missing backing keys count as missing, not failed", async () => {
    const { log } = buildLog();
    const cache = new MemoryCache({ capacity: 1_000 });
    const warmer = new CacheWarmer({
      source: log,
      cache,
      loader: async (keys) => new Map(keys.map((k) => [k, null])),
      config: config(),
    });
    const report = await warmer.runCycle();
    expect(report.keysPlanned).toBeGreaterThan(0);
    expect(report.keysMissing).toBe(report.keysPlanned);
    expect(report.keysWarmed).toBe(0);
    expect(report.loadFailures).toBe(0);
  });

  test("loader failures count per batch; continue policy keeps the cycle alive", async () => {
    const { log } = buildLog();
    const cache = new MemoryCache({ capacity: 1_000 });
    const warmer = new CacheWarmer({
      source: log,
      cache,
      loader: async (keys) => {
        if (keys.length > 2) throw new Error("boom");
        return new Map(keys.map((k) => [k, "v"]));
      },
      config: config({ maxBatchSize: 8, concurrency: 2 }),
    });
    const report = await warmer.runCycle();
    // 64 default maxBatch is overridden to 8; some batches exceed the 2-key limit and fail.
    expect(report.loadFailures).toBeGreaterThan(0);
    expect(report.keysWarmed).toBeGreaterThanOrEqual(0);
  });

  test("abort policy rethrows loader failure as WarmerError", async () => {
    const { log } = buildLog();
    const warmer = new CacheWarmer({
      source: log,
      cache: new MemoryCache({ capacity: 1_000 }),
      loader: async () => {
        throw new Error("backing store down");
      },
      config: config({ onError: "abort", maxBatchSize: 4, concurrency: 1 }),
    });
    let caught: unknown;
    try {
      await warmer.runCycle();
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeDefined();
    expect((caught as Error).message).toContain("backing store down");
  });

  test("constructor requires a loader outside dry-run", () => {
    const { log } = buildLog();
    expect(
      () =>
        new CacheWarmer({
          source: log,
          cache: new MemoryCache({ capacity: 10 }),
          config: config(),
        }),
    ).toThrow();
  });

  test("snapshot accumulates across cycles", async () => {
    const { log, store } = buildLog();
    const cache = new MemoryCache({ capacity: 1_000 });
    const warmer = new CacheWarmer({
      source: log,
      cache,
      loader: async (keys) => new Map(keys.map((k) => [k, store.get(k) ?? null])),
      config: config({ topKPerPartition: 3 }),
    });
    await warmer.warm(2);
    const snap = warmer.snapshot();
    expect(snap.cycles).toBe(2);
    expect(snap.messagesConsumed).toBe(100); // second cycle sees no new messages
    expect(snap.keysWarmedTotal).toBeGreaterThan(0);
    expect(snap.cache.size).toBeGreaterThan(0);
  });
});
