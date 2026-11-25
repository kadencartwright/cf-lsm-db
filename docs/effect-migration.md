# Migration to Effect (everything)

**Decision:** every TypeScript module in this repo is written in Effect 4
(`effect@4.1.4`, the version Alchemy already pins). That covers libraries,
hosts, apps, scripts and tests. Nothing on any path is plain-Promise code.

Only two things stay in other languages, because they are not TypeScript:

- the Rust lake-compute service;
- the Rust→wasm Parquet writer.

Both are reached through Effect services.

## Conventions

| Concern | Effect construct | Replaces |
|---|---|---|
| Dependencies (object store, clock, cache, catalog, lake-compute, source APIs) | `Context.Service` classes + `Layer`s | constructor injection, globals |
| Errors | `Schema.TaggedErrorClass` for errors that cross RPC/HTTP boundaries (serializable); `Data.TaggedError` inside a module | `SlateError` codes, thrown strings, `RpcResult` |
| Retries / backoff | shared `Schedule` policies (storage, HTTP, catalog conflicts) | 7+ hand-rolled loops |
| Leases, snapshots, read sessions, query leases | `Scope` + `Effect.acquireRelease` | manual `try/finally` |
| Single-flight steps, background work | `Semaphore`, `FiberHandle`, `Effect.forkScoped` | `running ??=` promises |
| Group commit, queues | `Queue`, `Deferred`, `Semaphore` | hand-built queues |
| Time | `Clock` (`TestClock` in tests) | `Date.now()`, `FakeClock` |
| Configuration | `Config` / `ConfigProvider` (Worker env, process env) | `JSON.parse(env.X ?? …)` |
| Data at boundaries (manifests, commit records, catalog JSON, HTTP bodies, RPC payloads) | `Schema` | hand parsing, `as` casts |
| Streams of versions / changes / pages | `Stream` | async generators |
| Worker HTTP routes | `effect/http` + `effect/http-api` (schema-typed endpoints) | hand-routed `fetch` |
| DO ⇄ Worker calls | `effect/rpc` groups with schema-typed payloads and errors | DO RPC + `wrap` / `unwrapRpc` |
| Durable Object classes | thin shells running a `ManagedRuntime` built from the object's Layer | ad hoc classes |
| Logging / metrics / tracing | `Effect.log*`, `Metric`, `Effect.fn` spans | `console.*`, counters objects |
| Scripts | `Effect.gen` programs run with the Node platform runtime | top-level `await` |
| Tests | `@effect/vitest` (`it.effect`, `TestClock`), property tests via `effect` `Arbitrary` where useful | `vitest` + manual promises |

### Hot loops

SST block encode/decode, k-way merges, bloom filters, Avro/Parquet codecs and
checksums are written as `Effect.fn` / `Effect.sync` at their boundaries, with
plain loops inside. Wrapping every byte or key iteration in an Effect would
cost far more than the work itself. This is also how Effect's own internals are
written.

Every phase gate includes a performance comparison against the
pre-migration baseline (`results/effect-baseline.json`).

### Durable Objects and Effect Cluster

`@effect/platform-cloudflare` runs Effect Cluster on Durable Objects, with each
object's SQLite as the system of record. The shard owners are deliberately
R2-authoritative (SQLite holds hints only), so they are **not** Cluster
entities. They use `effect/rpc` over DO RPC instead.

Whether the coordinators (export, layout, identity, views, ETL syncs) should
become Cluster entities or singletons is decided separately. Their durable
state already lives in the DB and lake, not in SQLite.

## Phases (each ends green: typecheck, boundaries, unit, workerd, e2e recovery, benchmark parity)

| # | Scope |
|---|---|
| 0 | Tooling: vitest 5, `@cloudflare/vitest-plugin` 1.9.x, `@effect/vitest`; performance baseline captured with the current code |
| 1 | `lsm-r2-db` foundations: error model, `ObjectStore` service (+ R2 / S3 / memory / counting / fault layers), `Clock`, `Config`, `Schema` for manifests, commit records and WAL headers |
| 2 | `lsm-r2-db` engine: `ShardEngine` as a service (commit pipeline, recovery, flush, compaction plan/install, GC, history, cursors, leases, snapshots, views), readers, compactor, `Database` facade, client |
| 3 | `lsm-r2-db` Cloudflare host: `ShardOwner` + `ViewRunner` on `ManagedRuntime`, `effect/rpc` between Worker and DOs, the engine HTTP API on `effect/http-api`, auth, queue consumer |
| 4 | `lsm-r2-db` scripts and tests fully on Effect; e2e recovery, lifecycle and throughput benchmarks |
| 5 | `lake-iceberg`: Avro, Parquet (TS writer + wasm service), appender, catalog core + DO/Node hosts (`http-api`), credentials, export, lake-compute client and container DO, compaction |
| 6 | Apps: analytics (capture, export coordinator, layout compactor, identity materializer, fresh queries), warehouse-sources (written in Effect from the start), plus their scripts and tests |
| 7 | Rivet host, root scripts (boundary checker), docs |

Public APIs change shape. Consumers in this repo move along with each phase,
because nothing outside the repo depends on these packages.

## Status

| Phase | State |
|---|---|
| 0 | done |
| 1–4 (`lsm-r2-db`) | done: engine, readers, compactor, `Database`, adapters, Cloudflare host, `ViewRunner`, HTTP API, client, scripts, unit + workerd tests. Gates: 45 unit, 26 workerd, 2 view-runner tests; e2e crash recovery PASS (40 in-flight batches killed, 26 committed without an ack, all atomic and deduplicated on retry); core bench at or above baseline except memtable point gets (−24%) and batched writes (−11%) |
| 5–7 | next |

## Deviations from the plan (and why)

- **DO ⇄ Worker calls use `wire.ts`, not `effect/rpc`.** A DO method runs its
  Effect and returns the `Exit` encoded for the wire (success value by
  structured clone, failure as the `SlateError` schema encoding). The caller's
  `shardClient(env, shard)` decodes it back into the same tagged error classes,
  so both sides are typed Effects and nothing crosses as an untyped throw.
  `effect/rpc` would add a protocol layer (framing, serialization, its own
  client) on top of DO RPC, which already provides typed method calls and
  structured clone; it bought nothing here and cost a second serialization.
- **HTTP routes use `HttpRouter` from `effect/http`, not `effect/http-api`.**
  The engine API is small and its bodies are already validated by hand-written
  parsers tied to the binary key encoding. Schema-typed endpoints remain an
  option for the app APIs (phase 6).
- **Errors that cross boundaries are `Schema.TaggedError` classes** (Effect 4's
  name for the schema-backed tagged error).
- **Durable Object classes run Effects with `Effect.runPromise` per call**
  rather than a `ManagedRuntime`; they need no services beyond what the engine
  instance already holds. The engine's lifetime is a `Scope` owned by the DO.
- **Fixture process control** (`scripts/local.ts`) uses `effect/process`
  for spawning and output, plus a synchronous `/proc` walk for the hard-kill
  path: Alchemy's sidecar puts workerd in its own process group, which the
  spawner's group kill does not reach, and a crash test must signal the whole
  tree immediately.
