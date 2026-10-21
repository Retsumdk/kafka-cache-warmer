import { describe, expect, test } from "bun:test";
import { KeyTouchTracker, planKeys, predictHotKeys } from "../src/predictor.js";
import { cacheKey, DEFAULT_CONFIG } from "../src/types.js";
import type { KafkaMessage } from "../src/types.js";

function msg(partition: number, key: string | null, timestamp: number): KafkaMessage {
  return { topic: "events", partition, offset: timestamp, key, value: "v", timestamp };
}

describe("KeyTouchTracker", () => {
  test("counts touches and skips keyless messages", () => {
    const t = new KeyTouchTracker(60_000);
    t.touch(msg(0, "a", 0));
    t.touch(msg(0, "a", 10));
    t.touch(msg(0, null, 10));
    expect(t.uniqueKeys).toBe(1);
    expect(t.totalTouches).toBe(2);
  });

  test("decays score by half-life between touches", () => {
    const t = new KeyTouchTracker(100);
    t.touch(msg(0, "a", 0)); // score 1
    t.touch(msg(0, "a", 100)); // decay 1*0.5 + 1 = 1.5
    t.touch(msg(0, "a", 300)); // decay 1.5*0.25 + 1 = 1.375
    const snap = t.snapshot();
    expect(snap.length).toBe(1);
    expect(snap[0]!.touches).toBe(3);
    // Floating point: 1*0.5 + 1 = 1.5; 1.5*0.5^(200/100) + 1 = 1.375.
    expect(Math.abs(snap[0]!.score - 1.375)).toBeLessThan(1e-12);
  });

  test("same key in different partitions is tracked separately", () => {
    const t = new KeyTouchTracker(60_000);
    t.touch(msg(0, "a", 0));
    t.touch(msg(1, "a", 0));
    expect(t.uniqueKeys).toBe(2);
  });

  test("rejects non-positive half-life", () => {
    expect(() => new KeyTouchTracker(0)).toThrow(RangeError);
    expect(() => new KeyTouchTracker(-5)).toThrow(RangeError);
  });
});

describe("predictHotKeys", () => {
  const halfLifeMs = 1_000;

  test("frequency ranks by raw touch count", () => {
    const t = new KeyTouchTracker(halfLifeMs);
    t.touch(msg(0, "hot", 0));
    t.touch(msg(0, "hot", 1));
    t.touch(msg(0, "hot", 2));
    t.touch(msg(0, "cold", 3));
    const plan = predictHotKeys(t, { ...DEFAULT_CONFIG, topic: "events" }, 10);
    expect(plan.strategy).toBe("hybrid");
    expect(plan.partitions[0]!.keys[0]!.key).toBe("hot");
  });

  test("recency ranks by last touch", () => {
    const t = new KeyTouchTracker(1_000_000);
    t.touch(msg(0, "old-frequent", 0));
    t.touch(msg(0, "old-frequent", 1));
    t.touch(msg(0, "recent", 2));
    const plan = predictHotKeys(
      t,
      { ...DEFAULT_CONFIG, topic: "events", strategy: "recency", minTouches: 1 },
      10,
    );
    expect(plan.partitions[0]!.keys[0]!.key).toBe("recent");
  });

  test("hybrid lets a burst of recent touches beat historical frequency", () => {
    const t = new KeyTouchTracker(100);
    for (let i = 0; i < 5; i++) t.touch(msg(0, "historical", i)); // 5 old touches
    t.touch(msg(0, "burst", 1_000)); // one very recent touch
    const plan = predictHotKeys(
      t,
      { ...DEFAULT_CONFIG, topic: "events", strategy: "hybrid", halfLifeMs: 100, minTouches: 1 },
      1_000,
    );
    // historical score decays to ~0 across 10 half-lives; burst stays 1.
    expect(plan.partitions[0]!.keys[0]!.key).toBe("burst");
  });

  test("minTouches filters rare keys out of the plan", () => {
    const t = new KeyTouchTracker(halfLifeMs);
    t.touch(msg(0, "once", 0));
    t.touch(msg(0, "twice", 0));
    t.touch(msg(0, "twice", 1));
    const plan = predictHotKeys(t, { ...DEFAULT_CONFIG, topic: "events", minTouches: 2 }, 10);
    expect(plan.partitions[0]!.keys.length).toBe(1);
    expect(plan.partitions[0]!.keys[0]!.key).toBe("twice");
  });

  test("topKPerPartition caps and partitions stay separate", () => {
    const t = new KeyTouchTracker(halfLifeMs);
    for (let i = 0; i < 5; i++) {
      for (let p = 0; p < 2; p++) {
        t.touch(msg(p, `k${i}`, i));
      }
    }
    const plan = predictHotKeys(
      t,
      { ...DEFAULT_CONFIG, topic: "events", topKPerPartition: 3, minTouches: 1 },
      100,
    );
    expect(plan.partitions.length).toBe(2);
    expect(plan.partitions[0]!.keys.length).toBe(3);
    expect(plan.partitions[1]!.keys.length).toBe(3);
  });

  test("identical input yields identical order (deterministic tie-break)", () => {
    const build = (): string[] => {
      const t = new KeyTouchTracker(halfLifeMs);
      for (let i = 0; i < 20; i++) t.touch(msg(0, `k${i % 7}`, i));
      return planKeys(predictHotKeys(t, { ...DEFAULT_CONFIG, topic: "events", minTouches: 1 }, 50));
    };
    expect(build()).toEqual(build());
  });

  test("plan reports cumulative stats", () => {
    const t = new KeyTouchTracker(halfLifeMs);
    t.touchAll([msg(0, "a", 0), msg(0, "a", 1), msg(1, "b", 2)]);
    const plan = predictHotKeys(t, { ...DEFAULT_CONFIG, topic: "events", minTouches: 1 }, 10);
    expect(plan.uniqueKeys).toBe(2);
    expect(plan.totalTouches).toBe(3);
    expect(plan.topic).toBe("events");
    expect(plan.partitions.length).toBe(2);
  });
});

describe("cacheKey", () => {
  test("is a stable composite", () => {
    expect(cacheKey("events", 3, "user-9")).toBe("events::3::user-9");
  });
});
