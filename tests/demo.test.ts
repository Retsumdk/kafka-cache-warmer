import { describe, expect, test } from "bun:test";
import { runDemo } from "../src/demo.js";

describe("runDemo", () => {
  test("is deterministic: two runs produce identical reports", async () => {
    const a = await runDemo();
    const b = await runDemo();
    expect(a).toEqual(b);
  });

  test("a warmed cache beats a cold cache on the same traffic window", async () => {
    const report = await runDemo();
    expect(report.coldHitRate).toBe(0);
    expect(report.warmedHitRate).toBeGreaterThan(0.5);
    expect(report.keysWarmed).toBeGreaterThan(0);
    expect(report.improvementPct).toBeGreaterThan(0);
  });

  test("options change the report deterministically", async () => {
    const report = await runDemo({ topKPerPartition: 10, messageCount: 1_000 });
    expect(report.messages).toBe(1_000);
    expect(report.topKPerPartition).toBe(10);
    expect(report.warmedHitRate).toBeGreaterThan(0);
  });
});
