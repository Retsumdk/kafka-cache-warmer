import { describe, expect, test } from "bun:test";
import { InMemoryKafkaLog } from "../src/log.js";
import { fnv1a32 } from "../src/hash.js";

describe("InMemoryKafkaLog", () => {
  test("routes keyed messages by hash, deterministically", () => {
    const log = new InMemoryKafkaLog({ partitionCount: 4 });
    const m1 = log.produce("events", "user-1", "v1", 0);
    const m2 = log.produce("events", "user-1", "v2", 1);
    expect(m1.partition).toBe(fnv1a32("user-1") % 4);
    expect(m2.partition).toBe(m1.partition);
    expect(m1.offset).toBe(0);
    expect(m2.offset).toBe(1);
  });

  test("balances keyless messages across partitions", () => {
    const log = new InMemoryKafkaLog({ partitionCount: 3 });
    for (let i = 0; i < 9; i++) log.produce("events", null, `v${i}`, i);
    const per = [0, 1, 2].map((p) => log.highWatermark("events", p));
    expect(per[0]).toBe(3);
    expect(per[1]).toBe(3);
    expect(per[2]).toBe(3);
  });

  test("fetch with fresh cursor reads the newest window", () => {
    const log = new InMemoryKafkaLog({ partitionCount: 1 });
    for (let i = 0; i < 10; i++) log.produce("events", `k${i}`, "v", i);
    const window = log.fetch("events", 0, { fromOffsetExclusive: -1, limit: 4 });
    expect(window.map((m) => m.offset)).toEqual([6, 7, 8, 9]);
  });

  test("exclusive cursor never replays consumed offsets", () => {
    const log = new InMemoryKafkaLog({ partitionCount: 1 });
    for (let i = 0; i < 5; i++) log.produce("events", `k${i}`, "v", i);
    const first = log.fetch("events", 0, { fromOffsetExclusive: -1, limit: 3 });
    expect(first.map((m) => m.offset)).toEqual([2, 3, 4]);
    const second = log.fetch("events", 0, { fromOffsetExclusive: 4, limit: 3 });
    expect(second).toEqual([]);
    log.produce("events", "k5", "v", 5);
    const third = log.fetch("events", 0, { fromOffsetExclusive: 4, limit: 3 });
    expect(third.map((m) => m.offset)).toEqual([5]);
  });

  test("fetch on an unknown topic or partition is empty, never a throw", () => {
    const log = new InMemoryKafkaLog({ partitionCount: 2 });
    expect(log.fetch("nope", 0, { fromOffsetExclusive: -1, limit: 5 })).toEqual([]);
    expect(log.fetch("events", 99, { fromOffsetExclusive: -1, limit: 5 })).toEqual([]);
    expect(log.highWatermark("nope", 0)).toBe(0);
  });

  test("partitions() is empty until the topic exists", () => {
    const log = new InMemoryKafkaLog({ partitionCount: 2 });
    expect(log.partitions("events")).toEqual([]);
    log.produce("events", "k", "v", 0);
    expect(log.partitions("events")).toEqual([0, 1]);
  });

  test("same key always lands in the same partition across log instances", () => {
    const a = new InMemoryKafkaLog({ partitionCount: 7 });
    const b = new InMemoryKafkaLog({ partitionCount: 7 });
    expect(a.produce("t", "x", "1", 0).partition).toBe(b.produce("t", "x", "2", 0).partition);
  });
});
