# kafka-cache-warmer

Restarted Kafka consumers pay a **cold-start tax**: their caches start empty,
so the first minutes of traffic miss the cache and hammer the backing store
until it re-warms. `kafka-cache-warmer` studies recent topic traffic, predicts
which keys a consumer is about to need (frequency, recency, or a decayed
hybrid score), and pre-loads them into the cache **before** the consumer asks.

Built by Retsumdk. MIT licensed.

## Why

Every consumer restart, rebalance, or deploy converts a warm cache into a
cold one. The backing store then absorbs the full read rate of the consumer
for the length of the warm-up window — exactly when the service is also
replaying lag, so the load lands on top of catch-up reads. Warming turns that
miss storm into a small, controlled, batched prefetch.

## How it works

```
KafkaSource ──windows──▶ KeyTouchTracker ──ranks──▶ WarmPlan
                            (per topic/partition)    │ top-K per partition
                                                     ▼
CacheStore ◀──fill── BackingLoader (batched, concurrency-capped)
```

- **Ports** (`src/types.ts`): `KafkaSource` (where messages come from),
  `BackingLoader` (where values live), `CacheStore` (where warmed values go).
  Production adapters implement these three interfaces; the library ships
  in-memory versions for tests and local runs.
- **Predictor** (`src/predictor.ts`): every `(topic, partition, key)` keeps a
  touch count and an exponentially decayed score (configurable half-life).
  Strategies: `frequency` (raw counts), `recency` (newest first), `hybrid`
  (decayed score). Ties break by key, so identical input yields identical
  plans.
- **Warmer** (`src/warmer.ts`): per-partition cursors consume a bounded
  window each cycle, keys are ranked, values are loaded in batches with a
  concurrency cap, and the cache is filled under composite keys
  (`topic::partition::key`) with a TTL. Dry-run mode plans without loading.
- **Cache** (`src/cache/memory.ts`): an LRU + TTL `CacheStore` implementation
  with hit/miss/eviction stats — swap it for Redis or whatever you run by
  implementing four methods.
- **Broker stand-in** (`src/log.ts`): a partitioned append-only log with
  hash routing (FNV-1a on the key) and round-robin for keyless messages, so
  tests and demos run offline and deterministically.

## Install

Node 18.17+ or Bun. The package builds itself on install (`prepare` script):

```bash
npm install github:Retsumdk/kafka-cache-warmer
```

or from a clone:

```bash
git clone https://github.com/Retsumdk/kafka-cache-warmer.git
cd kafka-cache-warmer
bun install
bun run build
```

## Usage

### CLI

```bash
# Deterministic benchmark: cold cache vs warmed cache on the same window.
node dist/cli-run.js demo
# → {"seed":20260719,...,"coldHitRate":0,"warmedHitRate":0.81,...}

# Warm from a JSONL traffic seed ({"key":"...","value":"..."} per line).
node dist/cli-run.js warm --seed-file examples/traffic.jsonl --top-k 2

# Or over generated synthetic traffic, two cycles, dry-run plan only.
node dist/cli-run.js warm --cycles 2 --dry-run --json
```

Exit codes: `0` ok, `1` runtime failure, `2` usage error. `help` prints all
flags.

### Library

```ts
import {
  CacheWarmer,
  InMemoryKafkaLog,
  MemoryCache,
  DEFAULT_CONFIG,
} from "kafka-cache-warmer";

// These two stand in for your broker and your database in local runs.
const log = new InMemoryKafkaLog({ partitionCount: 4 });
const store = new Map<string, string>();
for (let i = 0; i < 500; i++) {
  const key = `user-${i % 25}`;
  log.produce("events", key, JSON.stringify({ k: key, n: i }), i);
  if (!store.has(key)) store.set(key, "value-for-" + key);
}

const cache = new MemoryCache({ capacity: 1_000 });
const warmer = new CacheWarmer({
  source: log,          // implement KafkaSource over kafkajs in production
  cache,                // implement CacheStore over your cache in production
  loader: async (keys) => new Map(keys.map((k) => [k, store.get(k) ?? null])),
  config: { ...DEFAULT_CONFIG, topic: "events" },
});

const report = await warmer.runCycle();
console.log(report.keysPlanned, report.keysWarmed, report.keysMissing);
```

Expected output (deterministic input → deterministic plan):

```
50 50 0
```

### Connecting a real broker

```ts
import { Kafka } from "kafkajs";
import type { KafkaMessage, KafkaSource } from "kafka-cache-warmer";

class KafkajsSource implements KafkaSource {
  constructor(private readonly kafka: Kafka) {}
  partitions(topic: string): number[] {
    // return the partition ids for the topic
    throw new Error("implement with admin/metadata from your client");
  }
  async fetch(topic: string, partition: number, opts: {
    fromOffsetExclusive: number; limit: number;
  }): Promise<KafkaMessage[]> {
    // seek to fromOffsetExclusive + 1, read up to limit messages, map to
    // { topic, partition, offset, key, value, timestamp }
    throw new Error("implement with consumer.fetch / iterator");
  }
}
```

The warmer only ever *reads* — it does not join the consumer group, mutate
offsets, or produce.

## API

| Export | Purpose |
| --- | --- |
| `CacheWarmer` | The pipeline: consume → rank → load → fill. |
| `KeyTouchTracker` | Touch statistics with exponential decay. |
| `predictHotKeys(tracker, config, now)` | Rank keys, slice top-K per partition. |
| `planKeys(plan, maxKeys?)` | Flatten a plan to a capped, ordered key list. |
| `createBatchedLoader(loader, opts)` | Batch + concurrency cap; never rejects, reports `failedBatches`. |
| `MemoryCache` | LRU + TTL `CacheStore` with stats. |
| `InMemoryKafkaLog` | Offline `KafkaSource` with Kafka-like routing. |
| `runDemo(opts)` | The deterministic cold-vs-warmed benchmark. |
| `cacheKey`, `DEFAULT_CONFIG`, `VERSION` | Composite keys, defaults, version. |
| `WarmerError` | Coded errors (`CONFIG`, `VALIDATION`, `SOURCE`, `LOADER`, `ABORT`, `IO`). |

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `topic` | `"events"` | Topic to warm. |
| `strategy` | `"hybrid"` | `frequency` \| `recency` \| `hybrid`. |
| `topKPerPartition` | `40` | Keys kept per partition in the plan. |
| `maxKeys` | `400` | Global cap on keys loaded per cycle. |
| `minTouches` | `2` | Keys with fewer touches are never planned. |
| `halfLifeMs` | `60000` | Recency half-life for decayed scores. |
| `ttlMs` | `3600000` | TTL on entries written to the cache. |
| `windowSize` | `2000` | Messages fetched per partition per cycle. |
| `maxBatchSize` | `64` | Keys per loader batch. |
| `concurrency` | `4` | Batches in flight at once. |
| `onError` | `"continue"` | `continue` or `abort` on loader failure. |
| `dryRun` | `false` | Plan without loading or filling. |

## Development

```bash
bun install        # install dev dependencies
bun run typecheck  # tsc over src + tests, no emit
bun test           # bun test runner
bun run build      # tsc → dist/
bun run demo       # run the deterministic cold-vs-warmed benchmark
```

## License

MIT — see [LICENSE](LICENSE).
