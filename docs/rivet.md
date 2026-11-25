# Rivet + RustFS variant: local throughput ceiling

This variant runs the same `ShardEngine` inside Rivet Durable Objects (`@alchemy.run/rivet` 2.0.0-beta.87, `rivetdev/engine:3.0.0`) on this machine's Docker swarm. RustFS 1.0.6 is the S3 store, accessed through `src/core/s3store.ts`.

- Commands (optional host, `hosts/rivet`): `pnpm --filter @slate/lsm-r2-db-rivet-host up -- nodes=N [storage=tmpfs]`, then `… bench`, `… max`, and `… down`. The host imports only `@slate/lsm-r2-db` (+ `/adapters/s3`).
- Compaction runs in-process on the owner node. Rivet has no Queues.
- The load generator runs inside the swarm overlay network. No ports are published, apart from the Rivet engine's own deploy port.
- Measured on an AMD Ryzen 9 8945HS (16 threads), with every component on one machine. These numbers are local only. They are not production estimates.

## RustFS conditional writes (`pnpm --filter @slate/lsm-r2-db s3-check`, `results/rustfs-check.json`)

- Concurrent `If-None-Match: *` races: 500 keys with 64 writers each, and 0 violations. Earlier CLI and raw tests (1,000×64, plus 256 KiB bodies) also had 0 violations.
- `If-Match` CAS works.
- Ranged and suffix GET, ListObjectsV2 with start-after and pagination, and batch delete all work.
- The randomized engine model passes on 3 seeds with RustFS as the store.
- Not tested: RustFS distributed/erasure mode, and crash durability of RustFS itself.

## Raw RustFS PUT ceiling (single container)

| storage | c=16 | c=64 | c=256 |
|---|---|---|---|
| container disk (ext4/LVM, durable) | 343/s | 385/s | 380–439/s (p50 640–780 ms) |
| host tmpfs (NOT durable) | 3,772/s | 3,615/s | 3,622/s |

## Engine peaks (`results/rivet-throughput-{disk,tmpfs}.json`, one load-generator process)

| storage | Rivet nodes | point writes/s | 10-op batches/s (keys/s) | point reads/s |
|---|---:|---:|---:|---:|
| disk | 1 | 2,852 | 2,082 (20.8k) | 3,251 |
| disk | 2 | 3,555 | 2,374 (23.7k) | 5,784 |
| disk | 4 | 3,016 | 2,117 (21.2k) | 6,241 |
| disk | 8 | 3,378 | 1,800 (18.0k) | 6,014 |
| tmpfs | 1 | 3,304 | 2,735 (27.4k) | 3,353 |
| tmpfs | 2 | 3,593 | 3,864 (38.6k) | 5,266 |
| tmpfs | 4 | 4,126 | 1,670 (16.7k) | 2,703 |
| tmpfs | 8 | 3,477 | 2,793 (27.9k) | 5,043 |

With 4 load-generator processes at 8 nodes on tmpfs (`results/rivet-max-tmpfs-n8-p4.json`):

| workload | peak | host CPU at peak |
|---|---:|---:|
| writes, 16 shards | 3,620/s | 95% |
| batches | 3,160/s (31.6k keys/s) | 96% |
| reads | 3,976/s | 94% |

## Interpretation

- **Durable writes are bound by storage, at about 3,000–3,500 writes/s.** A single RustFS on this disk sustains about 400 PUT/s. Each commit costs two PUTs, so throughput is set by commit-group size, not by node count. Without the 2 ms batching window, 16 shards collapse to 200–900 writes/s at moderate concurrency.
- **Once storage is not the limit (tmpfs), the machine's CPU is.** The whole stack shares one box: API replicas, the Rivet gateway (which carries every call), the Node runtimes, RustFS and the load generator. At the peaks, host CPU was 94–96%. Adding Rivet nodes beyond 2 did not help, and neither did more load generators.
- **Read scaling.** Reads went from about 3,300/s on one node to about 5,000–6,200/s with 2 or more nodes, which then used 75–85% of host CPU.
- **Cross-run noise.** Single-run cells vary by ±20–30%. For example, tmpfs batches at 4 nodes came in at 1,670/s. Treat these as order-of-magnitude figures.
- **Few hot shards degrade under overload.** With 4 shards at 8 nodes, 4 load generators and c≥512, throughput fell to about 800–1,100 writes/s, with p50 around 400–800 ms, while host CPU was only about 38%. This is probably queueing inside each shard's serial publication chain or the Rivet gateway path. It has not been investigated.
- **Comparison with `alchemy dev` / workerd.** That setup peaked at about 1,335 writes/s and 3,800 reads/s, limited by its single thread. The Rivet variant reaches 2–3× that for writes, using the whole machine.
