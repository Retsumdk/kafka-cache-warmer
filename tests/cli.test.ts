import { describe, expect, test } from "bun:test";
import { parseArgs, USAGE } from "../src/cli.js";
import { main } from "../src/cli.js";
import { WarmerError } from "../src/errors.js";

describe("parseArgs", () => {
  test("--key value form", () => {
    const parsed = parseArgs(["demo", "--seed", "42"]);
    expect(parsed.command).toBe("demo");
    expect(parsed.flags.get("seed")).toBe("42");
  });

  test("--key=value form", () => {
    const parsed = parseArgs(["warm", "--strategy=hybrid"]);
    expect(parsed.flags.get("strategy")).toBe("hybrid");
  });

  test("boolean flags", () => {
    const parsed = parseArgs(["warm", "--dry-run", "--json"]);
    expect(parsed.flags.get("dry-run")).toBe(true);
    expect(parsed.flags.get("json")).toBe(true);
  });

  test("throws WarmerError on empty argv and unknown positionals", () => {
    expect(() => parseArgs([])).toThrow(WarmerError);
    expect(() => parseArgs(["demo", "stray"])).toThrow(WarmerError);
  });
});

function captureStdout(fn: () => Promise<number>): Promise<{ code: number; out: string }> {
  const chunks: string[] = [];
  const original = process.stdout.write.bind(process.stdout);
  process.stdout.write = ((chunk: string) => {
    chunks.push(chunk);
    return true;
  }) as typeof process.stdout.write;
  return fn()
    .then((code) => ({ code, out: chunks.join("") }))
    .finally(() => {
      process.stdout.write = original;
    });
}

describe("CLI commands", () => {
  test("help exits 0 and prints usage", async () => {
    const { code, out } = await captureStdout(() => main(["help"]));
    expect(code).toBe(0);
    expect(out).toContain("kcw");
    expect(out).toBe(USAGE);
  });

  test("demo prints a JSON report and exits 0", async () => {
    const { code, out } = await captureStdout(() => main(["demo", "--json"]));
    expect(code).toBe(0);
    const report = JSON.parse(out) as { warmedHitRate: number; coldHitRate: number };
    expect(report.warmedHitRate).toBeGreaterThan(report.coldHitRate);
  });

  test("warm synthetic traffic: exit 0, warmed keys, parseable JSON", async () => {
    const { code, out } = await captureStdout(() =>
      main(["warm", "--json", "--top-k", "10", "--cycles", "2"]),
    );
    expect(code).toBe(0);
    const parsed = JSON.parse(out) as {
      reports: { cycle: number; keysWarmed: number }[];
      snapshot: { cycles: number };
    };
    expect(parsed.reports.length).toBe(2);
    expect(parsed.snapshot.cycles).toBe(2);
  });

  test("warm --seed-file loads JSONL traffic", async () => {
    const { code, out } = await captureStdout(() =>
      main(["warm", "--json", "--seed-file", "examples/traffic.jsonl", "--top-k", "2"]),
    );
    expect(code).toBe(0);
    const parsed = JSON.parse(out) as { reports: { messagesConsumed: number }[] };
    expect(parsed.reports[0]?.messagesConsumed).toBeGreaterThan(0);
  });

  test("warm missing seed-file is an IO error with exit code 1", async () => {
    const chunks: string[] = [];
    const original = process.stderr.write.bind(process.stderr);
    process.stderr.write = ((chunk: string | Uint8Array) => {
      chunks.push(String(chunk));
      return true;
    }) as typeof process.stderr.write;
    try {
      const code = await main(["warm", "--seed-file", "/nonexistent/path.jsonl"]);
      expect(code).toBe(1);
      expect(chunks.join("")).toContain("cannot read --seed-file");
    } finally {
      process.stderr.write = original;
    }
  });

  test("unknown command exits 2 with usage on stderr", async () => {
    const chunks: string[] = [];
    const original = process.stderr.write.bind(process.stderr);
    process.stderr.write = ((chunk: string | Uint8Array) => {
      chunks.push(String(chunk));
      return true;
    }) as typeof process.stderr.write;
    try {
      const code = await main(["frobnicate"]);
      expect(code).toBe(2);
      expect(chunks.join("")).toContain('unknown command "frobnicate"');
    } finally {
      process.stderr.write = original;
    }
  });

  test("invalid strategy is a usage error (exit 2)", async () => {
    const chunks: string[] = [];
    const original = process.stderr.write.bind(process.stderr);
    process.stderr.write = ((chunk: string | Uint8Array) => {
      chunks.push(String(chunk));
      return true;
    }) as typeof process.stderr.write;
    try {
      const code = await main(["demo", "--strategy", "quantum"]);
      expect(code).toBe(2);
      expect(chunks.join("")).toContain("--strategy must be one of");
    } finally {
      process.stderr.write = original;
    }
  });
});
