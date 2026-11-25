/**
 * Static routing. A key's routing segment is everything before its first "/"
 * (or the whole key). Shard = FNV-1a(segment) mod shardCount. All keys sharing
 * a segment live on one shard, so ordered scans within a segment and atomic
 * batches within a segment are single-shard operations. There are no
 * cross-shard transactions and no global snapshot.
 */
export function routingSegment(key: Uint8Array): Uint8Array {
  const i = key.indexOf(0x2f);
  return i < 0 ? key : key.subarray(0, i);
}

export function shardFor(key: Uint8Array, shardCount: number): number {
  let h = 0x811c9dc5;
  for (const b of routingSegment(key)) {
    h ^= b;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h % shardCount;
}

export const shardObjectName = (shard: number) => `shard-${shard}`;
