import { describe, expect, test } from "bun:test";
import { fnv1a32, hashToUnit, mulberry32 } from "../src/hash.js";

describe("fnv1a32", () => {
  test("is deterministic", () => {
    expect(fnv1a32("key-1")).toBe(fnv1a32("key-1"));
  });

  test("distinguishes inputs", () => {
    expect(fnv1a32("key-1")).not.toBe(fnv1a32("key-2"));
  });

  test("stays in unsigned 32-bit range", () => {
    for (const s of ["", "a", "hello", "key-400", "topic::0::key-7"]) {
      const h = fnv1a32(s);
      expect(h).toBeGreaterThanOrEqual(0);
      expect(h).toBeLessThanOrEqual(0xffffffff);
    }
  });

  test("matches known FNV-1a vectors", () => {
    expect(fnv1a32("")).toBe(0x811c9dc5);
    expect(fnv1a32("a")).toBe(0xe40c292c);
  });

  test("seed changes the stream", () => {
    expect(fnv1a32("key-1", 0)).not.toBe(fnv1a32("key-1", 1));
  });
});

describe("hashToUnit", () => {
  test("returns [0,1)", () => {
    const u = hashToUnit("events::0::key-7");
    expect(u).toBeGreaterThanOrEqual(0);
    expect(u).toBeLessThan(1);
  });
});

describe("mulberry32", () => {
  test("same seed, same stream", () => {
    const a = mulberry32(42);
    const b = mulberry32(42);
    for (let i = 0; i < 10; i++) expect(a()).toBe(b());
  });

  test("different seeds diverge", () => {
    const a = mulberry32(42);
    const b = mulberry32(43);
    expect(a()).not.toBe(b());
  });
});
