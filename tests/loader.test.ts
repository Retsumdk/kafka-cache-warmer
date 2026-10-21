import { describe, expect, test } from "bun:test";
import { createBatchedLoader } from "../src/loader.js";

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("createBatchedLoader", () => {
  test("batches keys by maxBatchSize and merges results", async () => {
    const batches: string[][] = [];
    const loader = createBatchedLoader(async (keys) => {
      batches.push(keys);
      return new Map(keys.map((k) => [k, `v-${k}`]));
    }, { maxBatchSize: 2, concurrency: 4 });
    const result = await loader(["a", "b", "c", "d", "e"]);
    expect(batches.length).toBe(3);
    expect(batches[0]).toEqual(["a", "b"]);
    expect(batches[2]).toEqual(["e"]);
    expect(result.failedBatches).toBe(0);
    expect(result.values.get("e")).toBe("v-e");
  });

  test("caps concurrent batches", async () => {
    let inFlight = 0;
    let peak = 0;
    const loader = createBatchedLoader(async (keys) => {
      inFlight++;
      peak = Math.max(peak, inFlight);
      await sleep(5);
      inFlight--;
      return new Map(keys.map((k) => [k, "v"]));
    }, { maxBatchSize: 1, concurrency: 2 });
    await loader(["a", "b", "c", "d", "e", "f", "g"]);
    expect(peak).toBe(2);
  });

  test("counts failed batches and surfaces the first error without rejecting", async () => {
    const loader = createBatchedLoader(async (keys) => {
      if (keys.includes("bad")) throw new Error("boom");
      return new Map(keys.map((k) => [k, "v"]));
    }, { maxBatchSize: 1, concurrency: 1 });
    const result = await loader(["a", "bad", "c"]);
    expect(result.failedBatches).toBe(1);
    expect(result.firstError).toBeInstanceOf(Error);
    expect(result.values.get("a")).toBe("v");
    expect(result.values.get("bad")).toBeUndefined();
    expect(result.values.get("c")).toBe("v");
  });

  test("empty key list short-circuits", async () => {
    const loader = createBatchedLoader(async () => new Map<string, string | null>(), {
      maxBatchSize: 4,
      concurrency: 2,
    });
    const result = await loader([]);
    expect(result.values.size).toBe(0);
    expect(result.failedBatches).toBe(0);
  });
});
