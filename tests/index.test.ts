import { describe, test, expect } from "bun:test";
describe("kafka-cache-warmer", () => {
  test("module loads", async () => { const m = await import("./index"); expect(m).toBeDefined(); });
});
