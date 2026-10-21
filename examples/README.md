# Examples

## `traffic.jsonl` — seed file for the `warm` command

One JSON object per line; string `key` and string `value` are required,
`topic` is optional (default `events`):

```bash
node dist/cli-run.js warm --seed-file examples/traffic.jsonl --top-k 2
```

The same file works from a git install or a clone of this repo after
`bun install && bun run build`.

## Warm a real broker

Implement the `KafkaSource` port (two methods: `partitions(topic)` and
`fetch(topic, partition, { fromOffsetExclusive, limit })`) over your client
library, pass it to `CacheWarmer` with a `BackingLoader` that reads your
database, and a `CacheStore` that talks to your cache — see
`src/types.ts` for the exact shapes and `src/log.ts` for a reference
implementation.
