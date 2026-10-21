/**
 * A dependency-free, partitioned append-only message log that speaks the
 * KafkaSource port. It stands in for a real broker in tests and local
 * runs — produce with the same key-ordering semantics (hash routing on
 * non-null keys, round-robin otherwise) and replay bounded windows.
 *
 * Built by Retsumdk.
 */

import { fnv1a32 } from "./hash.js";
import type { KafkaMessage, KafkaSource } from "./types.js";

export interface InMemoryKafkaLogOptions {
  partitionCount: number;
}

export class InMemoryKafkaLog implements KafkaSource {
  readonly partitionCount: number;
  private readonly topics = new Map<string, KafkaMessage[][]>();

  constructor(opts?: Partial<InMemoryKafkaLogOptions>) {
    this.partitionCount = Math.max(1, opts?.partitionCount ?? 4);
  }

  partitions(topic: string): number[] {
    return this.topics.has(topic)
      ? Array.from({ length: this.partitionCount }, (_, i) => i)
      : [];
  }

  /** Append one message; returns the assigned partition and offset. */
  produce(topic: string, key: string | null, value: string, timestamp?: number): KafkaMessage {
    let partitions = this.topics.get(topic);
    if (!partitions) {
      partitions = Array.from({ length: this.partitionCount }, () => []);
      this.topics.set(topic, partitions);
    }
    const rr = this.roundRobinOf(topic, partitions);
    const partition =
      key !== null ? fnv1a32(key) % this.partitionCount : rr % this.partitionCount;
    const log = partitions[partition]!;
    const message: KafkaMessage = {
      topic,
      partition,
      offset: log.length,
      key,
      value,
      timestamp: timestamp ?? Date.now(),
    };
    log.push(message);
    return message;
  }

  highWatermark(topic: string, partition: number): number {
    return this.logOf(topic, partition).length;
  }

  fetch(
    topic: string,
    partition: number,
    opts: { fromOffsetExclusive: number; limit: number },
  ): KafkaMessage[] {
    const log = this.logOf(topic, partition);
    if (log.length === 0) return [];
    // Exclusive cursor: the first offset NOT yet consumed. A fresh cursor
    // (-1) starts at 0; once the backlog exceeds the limit, the window
    // slides to the newest `limit` messages instead of replaying history.
    const start = Math.max(opts.fromOffsetExclusive + 1, 0);
    const from = Math.max(start, log.length - Math.max(0, opts.limit));
    return log.slice(from, from + Math.max(0, opts.limit));
  }

  private logOf(topic: string, partition: number): KafkaMessage[] {
    const partitions = this.topics.get(topic);
    if (!partitions || partition < 0 || partition >= partitions.length) return [];
    return partitions[partition]!;
  }

  private roundRobinOf(topic: string, partitions: KafkaMessage[][]): number {
    // Smallest partition length keeps keyless messages balanced.
    let best = 0;
    for (let i = 1; i < partitions.length; i++) {
      if ((partitions[i]?.length ?? 0) < (partitions[best]?.length ?? 0)) best = i;
    }
    return best;
  }
}
