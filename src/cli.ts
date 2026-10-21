#!/usr/bin/env node
/**
 * The `kcw` CLI: `demo` runs the deterministic cold-vs-warmed benchmark,
 * `warm` runs the warming pipeline over generated or file-seeded traffic.
 * Zero runtime dependencies; JSON output; stable exit codes (0 ok, 1
 * runtime failure, 2 usage error).
 *
 * Built by Retsumdk.
 */

import { readFileSync } from "node:fs";
import { WarmerError, describeError, errorExitCode } from "./errors.js";
import { runDemo } from "./demo.js";
import { InMemoryKafkaLog } from "./log.js";
import { MemoryCache } from "./cache/memory.js";
import { CacheWarmer } from "./warmer.js";
import {
  DEFAULT_CONFIG,
  VERSION,
} from "./types.js";
import type { PredictStrategy, WarmerConfig, WarmCycleReport, WarmerSnapshot } from "./types.js";

export const USAGE = `kcw — kafka-cache-warmer ${VERSION}

Commands:
  kcw demo [--seed N] [--strategy S] [--top-k N] [--json]
      Run the deterministic cold-vs-warmed benchmark and print the report.
      Strategies: frequency | recency | hybrid (default: hybrid)

  kcw warm [--seed-file PATH] [--topic T] [--strategy S] [--top-k N]
           [--window N] [--max-keys N] [--min-touches N] [--ttl N]
           [--concurrency N] [--max-batch N] [--cycles N] [--dry-run] [--json]
      Run the warming pipeline over a traffic log. With --seed-file (JSONL:
      {"key": "...", "value": "..."} per line) the log is seeded from the
      file; otherwise deterministic synthetic traffic is generated. The
      report includes every cycle plus a cumulative snapshot.

  kcw help
      Show this message.

Exit codes: 0 ok · 1 runtime failure · 2 usage error
`;

export interface ParsedArgs {
  command: string;
  flags: Map<string, string | boolean>;
}

const STRATEGIES: readonly PredictStrategy[] = ["frequency", "recency", "hybrid"];

/** Parse `--key value`, `--key=value`, and boolean flags. */
export function parseArgs(argv: string[]): ParsedArgs {
  if (argv.length === 0) {
    throw new WarmerError("VALIDATION", "a command is required (demo | warm | help)");
  }
  const command = argv[0]!;
  const flags = new Map<string, string | boolean>();
  for (let i = 1; i < argv.length; i++) {
    const token = argv[i]!;
    if (!token.startsWith("--")) {
      throw new WarmerError("VALIDATION", `unexpected argument: ${token}`);
    }
    const body = token.slice(2);
    const eq = body.indexOf("=");
    if (eq >= 0) {
      flags.set(body.slice(0, eq), body.slice(eq + 1));
      continue;
    }
    const value = argv[i + 1];
    if (value !== undefined && !value.startsWith("--")) {
      flags.set(body, value);
      i++;
    } else {
      flags.set(body, true);
    }
  }
  return { command, flags };
}

function requireFlag(flags: Map<string, string | boolean>, name: string): string {
  const v = flags.get(name);
  if (typeof v !== "string" || v.length === 0) {
    throw new WarmerError("VALIDATION", `--${name} requires a value`);
  }
  return v;
}

function numberFlag(flags: Map<string, string | boolean>, name: string, fallback: number): number {
  const v = flags.get(name);
  if (v === undefined || v === true) return fallback;
  const n = Number(v);
  if (!Number.isFinite(n) || n < 0) {
    throw new WarmerError("VALIDATION", `--${name} must be a non-negative number, got ${String(v)}`);
  }
  return n;
}

function strategyFlag(flags: Map<string, string | boolean>): PredictStrategy {
  const v = flags.get("strategy");
  if (v === undefined || v === true) return "hybrid";
  if (typeof v === "string" && (STRATEGIES as readonly string[]).includes(v)) {
    return v as PredictStrategy;
  }
  throw new WarmerError("VALIDATION", `--strategy must be one of: ${STRATEGIES.join(", ")}`);
}

export async function run(args: string[]): Promise<number> {
  const parsed = parseArgs(args);
  const json = parsed.flags.get("json") === true;
  if (parsed.command === "help" || parsed.flags.get("help") === true) {
    process.stdout.write(USAGE);
    return 0;
  }
  if (parsed.command === "demo") {
    const report = await runDemo({
      seed: numberFlag(parsed.flags, "seed", 20260719),
      strategy: strategyFlag(parsed.flags),
      topKPerPartition: numberFlag(parsed.flags, "top-k", DEFAULT_CONFIG.topKPerPartition),
    });
    process.stdout.write(JSON.stringify(report, null, 2) + "\n");
    return 0;
  }
  if (parsed.command === "warm") {
    return warmCommand(parsed.flags, json);
  }
  process.stderr.write(`kcw: unknown command "${parsed.command}"\n\n${USAGE}`);
  return 2;
}

interface SeedLine {
  topic?: unknown;
  key?: unknown;
  value?: unknown;
}

function loadSeedFile(path: string): { log: InMemoryKafkaLog; store: Map<string, string>; lines: number } {
  let raw: string;
  try {
    raw = readFileSync(path, "utf-8");
  } catch (err) {
    throw new WarmerError("IO", `cannot read --seed-file ${path}: ${describeError(err)}`);
  }
  const log = new InMemoryKafkaLog({ partitionCount: 4 });
  const store = new Map<string, string>();
  let lines = 0;
  for (const line of raw.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    let parsed: SeedLine;
    try {
      parsed = JSON.parse(trimmed) as SeedLine;
    } catch {
      throw new WarmerError("VALIDATION", `--seed-file line ${lines + 1} is not valid JSON`);
    }
    if (typeof parsed.key !== "string" || typeof parsed.value !== "string") {
      throw new WarmerError("VALIDATION", `--seed-file line ${lines + 1} needs string "key" and "value"`);
    }
    const topic = typeof parsed.topic === "string" ? parsed.topic : "events";
    log.produce(topic, parsed.key, parsed.value, lines);
    store.set(parsed.key, parsed.value);
    lines++;
  }
  if (lines === 0) throw new WarmerError("VALIDATION", `--seed-file ${path} has no records`);
  return { log, store, lines };
}

async function warmCommand(flags: Map<string, string | boolean>, json: boolean): Promise<number> {
  const seedFile = flags.get("seed-file");
  const seeded = typeof seedFile === "string" ? loadSeedFile(seedFile) : null;
  const log = seeded?.log ?? new InMemoryKafkaLog({ partitionCount: 4 });
  const store = seeded?.store ?? new Map<string, string>();
  const topicFlag = flags.get("topic");
  const topic = typeof topicFlag === "string" && topicFlag.length > 0 ? topicFlag : "events";

  if (!seeded) {
    // Deterministic synthetic traffic: skewed hot keys over 4 partitions.
    const rand = mul32();
    for (let i = 0; i < 2_000; i++) {
      const n = Math.min(399, Math.floor(400 * Math.pow(rand(), 1.3))) + 1;
      const key = `key-${n}`;
      log.produce(topic, key, JSON.stringify({ k: key, payload: "v".repeat(24) }), i);
      if (!store.has(key)) store.set(key, JSON.stringify({ k: key, payload: "v".repeat(24) }));
    }
  }

  const config: WarmerConfig = {
    topic,
    strategy: strategyFlag(flags),
    topKPerPartition: numberFlag(flags, "top-k", DEFAULT_CONFIG.topKPerPartition),
    maxKeys: numberFlag(flags, "max-keys", DEFAULT_CONFIG.maxKeys),
    minTouches: numberFlag(flags, "min-touches", DEFAULT_CONFIG.minTouches),
    halfLifeMs: numberFlag(flags, "half-life", DEFAULT_CONFIG.halfLifeMs),
    ttlMs: numberFlag(flags, "ttl", DEFAULT_CONFIG.ttlMs),
    windowSize: numberFlag(flags, "window", DEFAULT_CONFIG.windowSize),
    maxBatchSize: numberFlag(flags, "max-batch", DEFAULT_CONFIG.maxBatchSize),
    concurrency: numberFlag(flags, "concurrency", DEFAULT_CONFIG.concurrency),
    onError: "continue",
    dryRun: flags.get("dry-run") === true,
  };

  const cache = new MemoryCache({ capacity: 10_000 });
  const warmer = new CacheWarmer({
    source: log,
    cache,
    config,
    loader: config.dryRun
      ? undefined
      : async (keys) => {
          const out = new Map<string, string | null>();
          for (const key of keys) out.set(key, store.get(key) ?? null);
          return out;
        },
  });

  const cycles = numberFlag(flags, "cycles", 1);
  const reports: WarmCycleReport[] = [];
  for (let i = 0; i < cycles; i++) {
    reports.push(await warmer.runCycle());
  }
  const snapshot: WarmerSnapshot = warmer.snapshot();

  if (json) {
    process.stdout.write(JSON.stringify({ config, reports, snapshot }, null, 2) + "\n");
  } else {
    process.stdout.write(
      `kafka-cache-warmer ${VERSION}\n` +
        `topic=${topic} strategy=${config.strategy} cycles=${cycles}${config.dryRun ? " (dry-run)" : ""}\n` +
        reports
          .map(
            (r) =>
              `cycle ${r.cycle}: messages=${r.messagesConsumed} unique=${r.uniqueKeys} ` +
              `planned=${r.keysPlanned} warmed=${r.keysWarmed} missing=${r.keysMissing} ` +
              `failed=${r.loadFailures} in ${r.elapsedMs}ms`,
          )
          .join("\n") +
        `\nsnapshot: ${JSON.stringify(snapshot)}\n`,
    );
  }
  return 0;
}

/** mulberry32 — local copy so the CLI owns its traffic stream. */
function mul32(): () => number {
  let a = 20260719 >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 0x1_0000_0000;
  };
}

export async function main(argv: string[]): Promise<number> {
  try {
    return await run(argv);
  } catch (err) {
    process.stderr.write(`kcw: ${describeError(err)}\n`);
    return errorExitCode(err);
  }
}
