/**
 * Batched, concurrency-capped execution of a BackingLoader. Keys are split
 * into batches, at most `concurrency` batches are in flight at once, and
 * results are merged into a single map.
 *
 * Built by Retsumdk.
 */

import type { BackingLoader, BatchedLoadResult } from "./types.js";

export interface BatchedLoaderOptions {
  maxBatchSize: number;
  concurrency: number;
}

export function createBatchedLoader(
  loader: BackingLoader,
  opts: BatchedLoaderOptions,
): (keys: string[]) => Promise<BatchedLoadResult> {
  const maxBatchSize = Math.max(1, Math.floor(opts.maxBatchSize));
  const concurrency = Math.max(1, Math.floor(opts.concurrency));
  return async (keys: string[]) => {
    const batches: string[][] = [];
    for (let i = 0; i < keys.length; i += maxBatchSize) {
      batches.push(keys.slice(i, i + maxBatchSize));
    }
    const values = new Map<string, string | null>();
    let failedBatches = 0;
    let firstError: unknown;
    if (batches.length === 0) return { values, failedBatches: 0 };
    let cursor = 0;
    const workers = Array.from({ length: Math.min(concurrency, batches.length) }, async () => {
      for (;;) {
        const index = cursor++;
        if (index >= batches.length) return;
        const batch = batches[index]!;
        try {
          const result = await loader(batch);
          for (const [k, v] of result) values.set(k, v);
        } catch (err) {
          failedBatches++;
          firstError ??= err;
        }
      }
    });
    await Promise.all(workers);
    return firstError === undefined
      ? { values, failedBatches: 0 }
      : { values, failedBatches, firstError };
  };
}
