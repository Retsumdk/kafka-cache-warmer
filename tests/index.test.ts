import { describe, expect, test } from "bun:test";
import * as api from "../src/index.js";

describe("public API surface", () => {
  test("exports the documented names with real values", () => {
    expect(api.VERSION).toBe("1.0.0");
    expect(typeof api.cacheKey).toBe("function");
    expect(typeof api.fnv1a32).toBe("function");
    expect(typeof api.mulberry32).toBe("function");
    expect(typeof api.InMemoryKafkaLog).toBe("function");
    expect(typeof api.MemoryCache).toBe("function");
    expect(typeof api.KeyTouchTracker).toBe("function");
    expect(typeof api.predictHotKeys).toBe("function");
    expect(typeof api.planKeys).toBe("function");
    expect(typeof api.createBatchedLoader).toBe("function");
    expect(typeof api.CacheWarmer).toBe("function");
    expect(typeof api.runDemo).toBe("function");
    expect(typeof api.WarmerError).toBe("function");
    expect(api.DEFAULT_CONFIG.strategy).toBe("hybrid");
  });
});
