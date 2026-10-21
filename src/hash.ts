/**
 * FNV-1a 32-bit hash — used for partition routing and the seeded PRNG.
 * Chosen because it is dependency-free, fast, and stable across runtimes,
 * which keeps plans deterministic.
 *
 * Built by Retsumdk.
 */

export function fnv1a32(input: string, seed = 0x811c9dc5): number {
  let hash = seed >>> 0;
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i) & 0xff;
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}

/** Deterministic PRNG (mulberry32) — same stream for the same seed. */
export function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 0x1_0000_0000;
  };
}
/** Map a hash to [0, 1) as a deterministic float. */
export function hashToUnit(input: string, seed?: number): number {
  return fnv1a32(input, seed) / 0x1_0000_0000;
}
