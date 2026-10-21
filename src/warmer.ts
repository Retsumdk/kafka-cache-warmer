/**
 * Cache warming pipeline: consume a window of Kafka traffic, rank keys,
 * batch-load their values from the backing store, and fill the cache —
 * before the consumer needs them.
 *
 * Built by Retsumdk.
 */

import { describeError } from "./errors.js";
import { createBatchedLoader } from "./loader.js";
import { KeyTouchTracker, planKeys, predictHotKeys } from "./predictor.js";
import { WarmerError } from "./errors.js";
import { cacheKey } from "./types.js";
import type {
  BackingLoader,
  CacheStore,
  KafkaSource,
  WarmCycleReport,
  WarmPlan,
  WarmerConfig,
  WarmerSnapshot,
} from "./types.js";

export interface CacheWarmerOptions {
  source: KafkaSource;
  cache: CacheStore;
  /** Backing-store loader; omitted in dry-run mode. */
  loader?: BackingLoader;
  config: WarmerConfig;
  /** Injectable clock; defaults to Date.now. */
  now?: () => number;
}

/**
 * Per-partition read cursors, the tracking state, and cumulative counters
 * live on the instance so multiple cycles advance rather than repeat.
 */
export class CacheWarmer {
  private readonly source: KafkaSource;
  private readonly cache: CacheStore;
  private readonly loader?: BackingLoader;
  private readonly config: WarmerConfig;
  private readonly now: () => number;
  private readonly cursors = new Map<number, number>();
  private readonly tracker: KeyTouchTracker;
  private cycleCounter = 0;
  private totals = {
    messagesConsumed: 0,
    keysPlanned: 0,
    keysWarmed: 0,
    keysMissing: 0,
    loadFailures: 0,
  };
  private lastPlan?: WarmPlan;

  constructor(opts: CacheWarmerOptions) {
    if (!opts.config.topic) throw new Error("config.topic is required");
    if (!opts.config.dryRun && !opts.loader) {
      throw new Error("a backing loader is required unless config.dryRun is set");
    }
    this.source = opts.source;
    this.cache = opts.cache;
    this.loader = opts.loader;
    this.config = opts.config;
    this.now = opts.now ?? (() => Date.now());
    this.tracker = new KeyTouchTracker(opts.config.halfLifeMs);
  }

  /** The plan produced by the most recent cycle (also set in dry-run). */
  get plan(): WarmPlan | undefined {
    return this.lastPlan;
  }

  /** Read the configured window, fold it into the tracker, rank, and fill. */
  async runCycle(): Promise<WarmCycleReport> {
    const t0 = this.now();
    const cycle = ++this.cycleCounter;
    const { topic, windowSize } = this.config;

    let messagesConsumed = 0;
    const partitionIds = await this.source.partitions(topic);
    for (const partition of partitionIds) {
      const from = this.cursors.get(partition) ?? -1;
      const window = await this.source.fetch(topic, partition, {
        fromOffsetExclusive: from,
        limit: windowSize,
      });
      if (window.length > 0) {
        this.cursors.set(partition, window[window.length - 1]!.offset);
        this.tracker.touchAll(window);
        messagesConsumed += window.length;
      }
    }

    const now = this.now();
    const plan = predictHotKeys(this.tracker, { ...this.config, topic }, now);
    this.lastPlan = plan;

    let keysWarmed = 0;
    let keysMissing = 0;
    let loadFailures = 0;
    const keys = planKeys(plan, this.config.maxKeys);

    if (!this.config.dryRun && keys.length > 0) {
      const loader = this.loader;
      if (!loader) throw new Error("loader missing in non-dry-run cycle");
      const batched = createBatchedLoader(loader, {
        maxBatchSize: this.config.maxBatchSize,
        concurrency: this.config.concurrency,
      });
      const result = await batched(keys);
      for (const [key, value] of result.values) {
        if (value === null) {
          keysMissing++;
          continue;
        }
        const partition = this.findPartition(plan, key);
        this.cache.set(cacheKey(topic, partition, key), value, {
          ttlMs: this.config.ttlMs,
        });
        keysWarmed++;
      }
      if (result.failedBatches > 0) {
        loadFailures = result.failedBatches;
        if (this.config.onError === "abort") {
          throw new WarmerError(
            "LOADER",
            `batched load failed: ${describeError(result.firstError)}`,
            result.firstError,
          );
        }
      }
    }

    this.totals.messagesConsumed += messagesConsumed;
    this.totals.keysPlanned += keys.length;
    this.totals.keysWarmed += keysWarmed;
    this.totals.keysMissing += keysMissing;
    this.totals.loadFailures += loadFailures;

    return {
      cycle,
      topic,
      strategy: this.config.strategy,
      messagesConsumed,
      uniqueKeys: plan.uniqueKeys,
      keysPlanned: keys.length,
      keysWarmed,
      keysMissing,
      loadFailures,
      dryRun: this.config.dryRun,
      elapsedMs: this.now() - t0,
    };
  }

  /** Run `count` cycles back to back, returning every report. */
  async warm(count = 1): Promise<WarmCycleReport[]> {
    const reports: WarmCycleReport[] = [];
    for (let i = 0; i < count; i++) {
      reports.push(await this.runCycle());
    }
    return reports;
  }

  /** Cumulative metrics, including the cache's own hit/miss counters. */
  snapshot(): WarmerSnapshot {
    return {
      cycles: this.cycleCounter,
      messagesConsumed: this.totals.messagesConsumed,
      uniqueKeys: this.tracker.uniqueKeys,
      keysWarmedTotal: this.totals.keysWarmed,
      loadFailuresTotal: this.totals.loadFailures,
      cache: this.cache.stats(),
    };
  }

  private findPartition(
    plan: WarmPlan,
    key: string,
  ): number {
    for (const p of plan.partitions) {
      for (const k of p.keys) {
        if (k.key === key) return p.partition;
      }
    }
    return -1;
  }
}
