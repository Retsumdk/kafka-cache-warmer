/**
 * Predictive key ranking. Every (topic, partition, key) accumulates a touch
 * count and an exponentially decayed score; strategies rank the keys and
 * the top slice per partition becomes the warm plan.
 *
 * Built by Retsumdk.
 */

import type { KafkaMessage, KeyScore, PartitionPlan, PredictStrategy, WarmPlan, WarmerConfig } from "./types.js";

interface KeyState {
  key: string;
  partition: number;
  touches: number;
  score: number;
  lastTouchAt: number;
}

/** Per-(partition, key) touch statistics with exponential decay. */
export class KeyTouchTracker {
  private readonly halfLifeMs: number;
  private readonly states = new Map<string, KeyState>();

  constructor(halfLifeMs = 60_000) {
    if (!Number.isFinite(halfLifeMs) || halfLifeMs <= 0) {
      throw new RangeError("halfLifeMs must be a positive finite number");
    }
    this.halfLifeMs = halfLifeMs;
  }

  /** Fold one message into the tracker (keyless messages are skipped). */
  touch(message: KafkaMessage): void {
    if (message.key === null) return;
    const id = `${message.partition}\u0000${message.key}`;
    const existing = this.states.get(id);
    if (existing) {
      const decay = Math.pow(0.5, (message.timestamp - existing.lastTouchAt) / this.halfLifeMs);
      existing.score = existing.score * decay + 1;
      existing.touches += 1;
      existing.lastTouchAt = Math.max(existing.lastTouchAt, message.timestamp);
    } else {
      this.states.set(id, {
        key: message.key,
        partition: message.partition,
        touches: 1,
        score: 1,
        lastTouchAt: message.timestamp,
      });
    }
  }

  touchAll(messages: Iterable<KafkaMessage>): void {
    for (const m of messages) this.touch(m);
  }

  get uniqueKeys(): number {
    return this.states.size;
  }

  get totalTouches(): number {
    let n = 0;
    for (const s of this.states.values()) n += s.touches;
    return n;
  }

  /** All states, most recently touched first. */
  snapshot(): KeyState[] {
    return [...this.states.values()].sort(
      (a, b) => b.lastTouchAt - a.lastTouchAt || (a.key < b.key ? -1 : 1),
    );
  }
}

/**
 * Rank keys under a strategy and slice the top K per partition.
 * Ties break by key ascending so identical input yields identical plans.
 */
export function predictHotKeys(
  tracker: KeyTouchTracker,
  config: Pick<WarmerConfig, "strategy" | "topKPerPartition" | "minTouches" | "halfLifeMs"> & { topic: string },
  now: number,
): WarmPlan {
  const strategy: PredictStrategy = config.strategy;
  const byPartition = new Map<number, KeyState[]>();
  for (const state of tracker.snapshot()) {
    if (state.touches < config.minTouches) continue;
    let list = byPartition.get(state.partition);
    if (!list) {
      list = [];
      byPartition.set(state.partition, list);
    }
    list.push(state);
  }

  const partitions: PartitionPlan[] = [];
  for (const [partition, list] of byPartition) {
    const scored: KeyScore[] = list.map((s) => ({
      key: s.key,
      partition,
      score: rankScore(strategy, s, now, config.halfLifeMs),
      touches: s.touches,
      lastTouchAt: s.lastTouchAt,
    }));
    scored.sort((a, b) => b.score - a.score || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const sliced = scored.slice(0, Math.max(config.topKPerPartition, 0));
    if (sliced.length > 0) partitions.push({ partition, keys: sliced });
  }
  partitions.sort((a, b) => a.partition - b.partition);

  return {
    topic: config.topic,
    strategy,
    computedAt: now,
    uniqueKeys: tracker.uniqueKeys,
    totalTouches: tracker.totalTouches,
    partitions,
  };
}

/** Flatten a plan to an ordered, globally capped key list. */
export function planKeys(plan: WarmPlan, maxKeys = Number.POSITIVE_INFINITY): string[] {
  const keys: string[] = [];
  outer: for (const p of plan.partitions) {
    for (const k of p.keys) {
      if (keys.length >= maxKeys) break outer;
      keys.push(k.key);
    }
  }
  return keys;
}

function rankScore(
  strategy: PredictStrategy,
  state: KeyState,
  now: number,
  halfLifeMs: number,
): number {
  switch (strategy) {
    case "frequency":
      return state.touches;
    case "recency":
      return state.lastTouchAt;
    case "hybrid":
      // Decay the recorded score from its last touch to `now`.
      return state.score * Math.pow(0.5, (now - state.lastTouchAt) / halfLifeMs);
  }
}
