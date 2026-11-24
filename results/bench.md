# Local benchmark (measured, emulated)

Machine: AMD Ryzen 9 8945HS w/ Radeon 780M Graphics (16 logical CPUs, 60 GiB), Node v24.19.0, 2026-11-24T23:28:03.593Z. N=400, values 128 B. Local `alchemy dev` (workerd + local simulators); latencies are local HTTP round-trips, not production estimates.

- **group-2ms**: default: 2 ms group window, pipeline depth 2, 4 KiB blocks, 2 MiB flush — `{"groupDelayMs":2,"pipelineDepth":2,"blockBytes":4096,"flushBytes":2097152}`
- **no-group**: no batching window (groupDelayMs 0), pipeline depth 1 — `{"groupDelayMs":0,"pipelineDepth":1,"blockBytes":4096,"flushBytes":2097152}`
- **group-10ms**: 10 ms group window, pipeline depth 2 — `{"groupDelayMs":10,"pipelineDepth":2,"blockBytes":4096,"flushBytes":2097152}`
- **small-blocks**: 2 ms window, 1 KiB blocks, 64 KiB flush threshold (more L0 tables, finer ranged reads) — `{"groupDelayMs":2,"pipelineDepth":2,"blockBytes":1024,"flushBytes":65536,"l0CompactTrigger":4}`

| config | phase | n | conc | ops/s | p50 ms | p95 ms | p99 ms | owner R2 A | owner R2 B | reader R2 B | compactor R2 A/B | commits | avg group | DO req | SQLite writes | alarms | max pending B | max mem B |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| group-2ms | point-write c=1 | 200 | 1 | 45.8 | 21.13 | 24.68 | 40.08 | 406 | 0 | 0 | 0/0 | 200 | 1 | 202 | 3 | 2 | 146 | 30690 |
| group-2ms | point-write c=32 | 400 | 32 | 629.2 | 46.21 | 73.08 | 77.71 | 58 | 0 | 0 | 0/0 | 29 | 13.79 | 401 | 0 | 0 | 4736 | 93090 |
| group-2ms | batch-write 10 ops c=8 | 100 | 8 | 241.6 | 32.61 | 49.33 | 52.95 | 44 | 0 | 0 | 0/0 | 22 | 4.55 | 101 | 0 | 0 | 11840 | 249090 |
| group-2ms | flush + compaction |  |  |  |  |  |  | 4 | 2 | 0 | 1/2 | 2 | 0 | 7 | 0 | 0 | 0 | 0 |
| group-2ms | owner point-read c=16 (cold DO cache) | 400 | 16 | 2953.7 | 4.84 | 9.44 | 12.21 | 0 | 15 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| group-2ms | owner point-read c=16 (warm) | 400 | 16 | 3251.9 | 4.52 | 8.62 | 10.27 | 0 | 0 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| group-2ms | snapshot point-read c=16 (reader, cold) | 400 | 16 | 2748.5 | 3.52 | 6.93 | 54.74 | 0 | 0 | 83 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| group-2ms | owner scan limit=100 c=4 | 40 | 4 | 1659.2 | 1.84 | 6.91 | 7.1 | 0 | 0 | 0 | 0/0 | 0 | 0 | 41 | 0 | 0 | 0 | 0 |
| group-2ms | snapshot scan limit=100 c=4 (reader) | 40 | 4 | 623.9 | 2.48 | 43.62 | 43.7 | 0 | 0 | 73 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| group-2ms | idempotent retry c=16 (dedup hits) | 200 | 16 | 2751.7 | 4.98 | 8.67 | 10.66 | 0 | 0 | 0 | 0/0 | 0 | 0 | 201 | 0 | 0 | 0 | 0 |
| no-group | point-write c=1 | 200 | 1 | 56.3 | 17.06 | 20.3 | 36.76 | 406 | 0 | 0 | 0/0 | 200 | 1 | 202 | 3 | 2 | 146 | 30690 |
| no-group | point-write c=32 | 400 | 32 | 427.1 | 70.57 | 82.88 | 85.92 | 104 | 0 | 0 | 0/0 | 52 | 7.69 | 401 | 0 | 0 | 4588 | 93090 |
| no-group | batch-write 10 ops c=8 | 100 | 8 | 164.2 | 45.43 | 67.5 | 67.91 | 80 | 0 | 0 | 0/0 | 39 | 2.56 | 101 | 1 | 0 | 10360 | 249090 |
| no-group | flush + compaction |  |  |  |  |  |  | 4 | 2 | 0 | 1/2 | 2 | 0 | 7 | 0 | 0 | 0 | 0 |
| no-group | owner point-read c=16 (cold DO cache) | 400 | 16 | 2737.4 | 5.33 | 10.3 | 12.6 | 0 | 15 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| no-group | owner point-read c=16 (warm) | 400 | 16 | 2779.6 | 5.22 | 9.46 | 11.7 | 0 | 0 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| no-group | snapshot point-read c=16 (reader, cold) | 400 | 16 | 2816.1 | 3.93 | 10.1 | 39.36 | 0 | 0 | 59 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| no-group | owner scan limit=100 c=4 | 40 | 4 | 1661.3 | 2.08 | 3.83 | 4.04 | 0 | 0 | 0 | 0/0 | 0 | 0 | 41 | 0 | 0 | 0 | 0 |
| no-group | snapshot scan limit=100 c=4 (reader) | 40 | 4 | 836.3 | 1.66 | 31.64 | 31.75 | 0 | 0 | 49 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| no-group | idempotent retry c=16 (dedup hits) | 200 | 16 | 2830.4 | 5.18 | 9.23 | 9.9 | 0 | 0 | 0 | 0/0 | 0 | 0 | 201 | 0 | 0 | 0 | 0 |
| group-10ms | point-write c=1 | 200 | 1 | 32.8 | 30.47 | 33.34 | 51.53 | 406 | 0 | 0 | 0/0 | 200 | 1 | 202 | 3 | 2 | 146 | 30690 |
| group-10ms | point-write c=32 | 400 | 32 | 775.4 | 35.94 | 58.53 | 64.79 | 34 | 0 | 0 | 0/0 | 17 | 23.53 | 401 | 0 | 0 | 4736 | 93090 |
| group-10ms | batch-write 10 ops c=8 | 100 | 8 | 237.3 | 32.23 | 34.14 | 34.34 | 26 | 0 | 0 | 0/0 | 13 | 7.69 | 101 | 0 | 0 | 11840 | 249090 |
| group-10ms | flush + compaction |  |  |  |  |  |  | 4 | 2 | 0 | 1/2 | 2 | 0 | 7 | 0 | 0 | 0 | 0 |
| group-10ms | owner point-read c=16 (cold DO cache) | 400 | 16 | 3037 | 4.64 | 9.21 | 10.16 | 0 | 15 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| group-10ms | owner point-read c=16 (warm) | 400 | 16 | 3407.7 | 4.27 | 7.54 | 8.08 | 0 | 0 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| group-10ms | snapshot point-read c=16 (reader, cold) | 400 | 16 | 2552.6 | 3.77 | 9.84 | 59.25 | 0 | 0 | 108 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| group-10ms | owner scan limit=100 c=4 | 40 | 4 | 1558 | 2.03 | 5.67 | 5.75 | 0 | 0 | 0 | 0/0 | 0 | 0 | 41 | 0 | 0 | 0 | 0 |
| group-10ms | snapshot scan limit=100 c=4 (reader) | 40 | 4 | 673.8 | 2.14 | 37.53 | 37.6 | 0 | 0 | 52 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| group-10ms | idempotent retry c=16 (dedup hits) | 200 | 16 | 2966.1 | 4.77 | 8.1 | 8.43 | 0 | 0 | 0 | 0/0 | 0 | 0 | 201 | 0 | 0 | 0 | 0 |
| small-blocks | point-write c=1 | 200 | 1 | 45.6 | 21.26 | 24.83 | 43.6 | 406 | 0 | 0 | 0/0 | 200 | 1 | 202 | 3 | 2 | 146 | 30690 |
| small-blocks | point-write c=32 | 400 | 32 | 414.5 | 69.4 | 107.68 | 107.94 | 103 | 0 | 0 | 0/0 | 51 | 8 | 402 | 0 | 2 | 4736 | 65634 |
| small-blocks | batch-write 10 ops c=8 | 100 | 8 | 242.5 | 22.67 | 75.19 | 75.32 | 34 | 0 | 0 | 0/0 | 15 | 7.69 | 103 | 1 | 5 | 11840 | 77376 |
| small-blocks | flush + compaction |  |  |  |  |  |  | 4 | 2 | 0 | 1/8 | 2 | 0 | 8 | 0 | 2 | 0 | 0 |
| small-blocks | owner point-read c=16 (cold DO cache) | 400 | 16 | 2722.1 | 4.51 | 14.04 | 16.45 | 0 | 58 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| small-blocks | owner point-read c=16 (warm) | 400 | 16 | 3493.8 | 4.11 | 7.4 | 8.45 | 0 | 0 | 0 | 0/0 | 0 | 0 | 401 | 0 | 0 | 0 | 0 |
| small-blocks | snapshot point-read c=16 (reader, cold) | 400 | 16 | 3163.2 | 3.54 | 9.13 | 21.51 | 0 | 0 | 77 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| small-blocks | owner scan limit=100 c=4 | 40 | 4 | 1740.3 | 2.07 | 3.47 | 3.51 | 0 | 0 | 0 | 0/0 | 0 | 0 | 41 | 0 | 0 | 0 | 0 |
| small-blocks | snapshot scan limit=100 c=4 (reader) | 40 | 4 | 660.6 | 1.85 | 42.18 | 42.33 | 0 | 0 | 89 | 0/0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| small-blocks | idempotent retry c=16 (dedup hits) | 200 | 16 | 3002.7 | 4.69 | 10.44 | 10.6 | 0 | 0 | 0 | 0/0 | 0 | 0 | 201 | 0 | 0 | 0 | 0 |
