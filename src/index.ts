/**
 * Public API of kafka-cache-warmer.
 *
 * Built by Retsumdk.
 */

// Contracts
export type {
  BackingLoader,
  BatchedLoadResult,
  CacheEntry,
  CacheStats,
  CacheStore,
  ErrorPolicy,
  KafkaMessage,
  KafkaSource,
  KeyScore,
  PartitionPlan,
  PredictStrategy,
  WarmCycleReport,
  WarmPlan,
  WarmerConfig,
  WarmerSnapshot,
} from "./types.js";
export { cacheKey, DEFAULT_CONFIG, VERSION } from "./types.js";
export { WarmerError, describeError, errorExitCode } from "./errors.js";
export type { WarmerErrorCode } from "./errors.js";
export { fnv1a32, hashToUnit, mulberry32 } from "./hash.js";

// In-memory Kafka stand-in + cache
export { InMemoryKafkaLog } from "./log.js";
export type { InMemoryKafkaLogOptions } from "./log.js";
export { MemoryCache } from "./cache/memory.js";
export type { MemoryCacheOptions } from "./cache/memory.js";

// Prediction + execution
export { KeyTouchTracker, planKeys, predictHotKeys } from "./predictor.js";
export { createBatchedLoader } from "./loader.js";
export type { BatchedLoaderOptions } from "./loader.js";
export { CacheWarmer } from "./warmer.js";
export type { CacheWarmerOptions } from "./warmer.js";

// Demo + CLI
export { runDemo } from "./demo.js";
export type { DemoOptions, DemoReport } from "./demo.js";
export { main as runCli, parseArgs, run as runCommand, USAGE } from "./cli.js";
export type { ParsedArgs } from "./cli.js";
