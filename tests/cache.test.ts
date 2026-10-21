import { describe, expect, test } from "bun:test";
import { MemoryCache } from "../src/cache/memory.js";

describe("MemoryCache", () => {
  test("set/get/has/delete round-trip", () => {
    const c = new MemoryCache({ capacity: 10 });
    c.set("a", "1");
    expect(c.has("a")).toBe(true);
    expect(c.get("a")?.value).toBe("1");
    c.delete("a");
    expect(c.get("a")).toBeUndefined();
    expect(c.has("a")).toBe(false);
  });

  test("entries expire after ttl (injectable clock)", () => {
    let t = 1_000;
    const c = new MemoryCache({ capacity: 10, now: () => t });
    c.set("a", "1", { ttlMs: 500 });
    expect(c.get("a")?.value).toBe("1");
    t = 1_499;
    expect(c.get("a")?.value).toBe("1");
    t = 1_500;
    expect(c.get("a")).toBeUndefined();
    // Expired entry frees the slot without counting an eviction.
    expect(c.stats().misses).toBe(1);
    expect(c.stats().evictions).toBe(0);
    expect(c.size()).toBe(0);
  });

  test("has() answers expiry without bumping hit/miss counters", () => {
    let t = 0;
    const c = new MemoryCache({ capacity: 10, now: () => t });
    c.set("a", "1", { ttlMs: 100 });
    expect(c.has("a")).toBe(true);
    t = 101;
    expect(c.has("a")).toBe(false);
    expect(c.stats()).toEqual({ hits: 0, misses: 0, sets: 1, evictions: 0, size: 0 });
  });

  test("evicts least-recently-used when full", () => {
    const c = new MemoryCache({ capacity: 2 });
    c.set("a", "1");
    c.set("b", "2");
    c.get("a"); // a is now most recently used
    c.set("c", "3"); // evicts b
    expect(c.has("b")).toBe(false);
    expect(c.has("a")).toBe(true);
    expect(c.has("c")).toBe(true);
    expect(c.stats().evictions).toBe(1);
  });

  test("overwriting a key does not evict", () => {
    const c = new MemoryCache({ capacity: 2 });
    c.set("a", "1");
    c.set("b", "2");
    c.set("a", "1b");
    expect(c.stats().evictions).toBe(0);
    expect(c.get("a")?.value).toBe("1b");
  });

  test("entries without ttl never expire", () => {
    let t = 0;
    const c = new MemoryCache({ capacity: 10, now: () => t });
    c.set("a", "1");
    t += 1_000_000_000;
    expect(c.get("a")?.value).toBe("1");
  });

  test("rejects non-positive capacity", () => {
    expect(() => new MemoryCache({ capacity: 0 })).toThrow(RangeError);
  });

  test("counters track hits, misses and sets", () => {
    const c = new MemoryCache({ capacity: 10 });
    c.set("a", "1");
    c.get("a");
    c.get("zzz");
    const s = c.stats();
    expect(s.hits).toBe(1);
    expect(s.misses).toBe(1);
    expect(s.sets).toBe(1);
    expect(s.size).toBe(1);
  });
});
