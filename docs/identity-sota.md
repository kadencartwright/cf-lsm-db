# Identity merging: state of the art, and where our design stands

**Sources**

- Two research passes by Grok 4.7: PostHog internals, and other systems.
- Both cite primary docs and code; links are kept inline below.
- Treat closed vendors as documented behavior, not audited code. Items marked
  *unverified* were not confirmed from a primary source.

Our design is in [identity-design.md](identity-design.md) (option B, implemented).

## 1. The landscape in one table

| System | Matching | Who survives | Guards | Undo | When queries see it / history |
|---|---|---|---|---|---|
| **PostHog** | deterministic (`$identify`, `$create_alias`, `$merge_dangerously`) | the person that owns the target distinct_id (identify: the logged-in one); person UUID = UUIDv5(team, first distinct_id) | denylist (≈20 placeholder ids, quoted forms too); refuses a merge whose *source* is already identified (`$merge_dangerously` bypasses); move limit 10,000 ids per merge | split API: moves ids to new persons; past events "unspecified" | `person_id` stamped at ingest; small overrides table joined at query; Dagster squash rewrites events, then deletes overrides |
| **Segment Unify** | deterministic, real time | oldest unmerged profile | blocklist; per-type limits (`user_id` = 1 ever, others 5 per window); priority demotes the conflicting id; 100 merges / 1,000 ids per profile | none documented | real time; recursive merges followed on read |
| **Snowplow Identities** (2026) | deterministic, at enrichment | the **older** `snowplow_id`; emits `identity_merge` events | "unique identifiers": a conflict **forks** instead of merging | removing an id does not undo | stream immediately; warehouse reconciles from merge events |
| **RudderStack Profiles** | deterministic co-occurrence graph in the warehouse | earliest-anchor hash, carried forward | regex/exact filters; directional cardinality rules (a violation drops **all** that source's edges, sticky) | `rebase_incremental`: rebuild from raw edges | batch (incremental, 96 h overlap); join, no event rewrite |
| **Mixpanel Simplified** (2023, default 2024) | first event carrying `$user_id` + `$device_id` | `$user_id` (exactly one per cluster, unlimited devices) | two known users can never merge; removed `$merge` and the old 500-id cap | none | activity feed immediately; reports ≤ 24 h; retroactive |
| **Amplitude** | device, then user id | the existing user's id | never merges two user ids; `reset()` on logout | in-project: no | dashboards map at query time; raw exports often unmapped (≈5 % DAU difference) |
| **Heap** | `identify` pulls anonymous history in | the identity string | sentinel blocklist; server API: 10 anonymous ids per identity per month | "impossible" | in-app immediate; S3 exports need a migrations join |
| Jitsu, Matomo, Countly, OpenPanel, Umami | anonymous → user id only, no graph | the user id | little or none | none | mostly forward-only; OpenPanel's funnels miss pre-identify history |
| Splink, Zingg (entity resolution) | probabilistic (Fellegi-Sunter / learned) | per-run cluster id (Zingg's stable id is Enterprise-only) | the threshold only | rerun | batch; documented failure: transitive mega-clusters |

Sources:
[PostHog identify](https://posthog.com/docs/product-analytics/identify) ·
[PostHog person processing](https://posthog.com/handbook/engineering/person-processing) ·
[person-merge-service.ts](https://github.com/PostHog/posthog/blob/master/nodejs/src/ingestion/common/persons/person-merge-service.ts) ·
[personhog-identity](https://github.com/PostHog/posthog/blob/master/rust/personhog-identity/README.md) ·
[PoE.md](https://github.com/PostHog/posthog/blob/master/nodejs/src/ingestion/common/persons/PoE.md) ·
[Segment identity resolution](https://www.twilio.com/docs/segment/unify/identity-resolution/identity-resolution-settings) ·
[Segment limits](https://www.twilio.com/docs/segment/unify/product-limits) ·
[Snowplow merges](https://docs.snowplow.io/docs/identities/concepts/merges/) ·
[Snowplow unique ids](https://docs.snowplow.io/docs/identities/concepts/unique-identifiers/) ·
[RudderStack cardinality](https://www.rudderstack.com/docs/profiles/dev-docs/advanced-id-stitcher-features/id-graph-cardinality-rules/) ·
[RudderStack operations](https://www.rudderstack.com/docs/profiles/dev-docs/advanced-id-stitcher-features/advanced-operations/) ·
[Mixpanel migration](https://docs.mixpanel.com/docs/tracking-methods/id-management/migrating-to-simplified-id-merge-system) ·
[Amplitude ID assignment](https://amplitude.com/docs/data/sources/amplitude-id-assignment) ·
[Heap identify](https://developers.heap.io/docs/using-identify) ·
[Heap server identify](https://developers.heap.io/reference/identify-1) ·
[Splink clustering](https://moj-analytical-services.github.io/splink/api_docs/clustering.html) ·
[Zingg](https://www.zingg.ai/platform)

## 2. PostHog in detail (the closest reference)

### Model

- `distinct_id` is caller-supplied. A person owns many of them.
- Postgres is the source of truth: `posthog_person` with `is_identified` and
  `version`, and `posthog_persondistinctid`. The graph is moving into the Rust
  "personhog" services.
- ClickHouse holds read copies (`person`, `person_distinct_id2`), using
  `ReplacingMergeTree(version)`.

### Deterministic person ids

- The person UUID is UUIDv5(team, the distinct_id it was created from).
- An event whose distinct_id was never merged therefore needs **no lookup and no
  override**: its person id is computable.
- `persondistinctid.version = 0` marks exactly that case.

### Merge

| step | rule |
|---|---|
| direction | identify merges the anonymous person into the target's person |
| properties: target | keeps its keys |
| properties: source | fills the gaps |
| properties: the merge event | its `$set` overwrites, then `$set_once` fills what is still empty |

`$set` order is **ingestion order, not event time**: a late retry can clobber
a newer value. PostHog accepts that.

### Guards

- Denylist, case-insensitive plus quoted forms: `anonymous`, `guest`,
  `distinctid`, `distinct_id`, `id`, `not_authenticated`, `email`, `undefined`,
  `true`, `false`.
- Denylist, case-sensitive: `[object Object]`, `NaN`, `None`, `none`, `null`,
  `0`, `$posthog_cookieless`.
- Also refused: empty or whitespace-only ids, NUL, more than 400 code points.
- A merge is refused if the **source** person is already identified. A refused
  merge keeps the event and emits an ingestion warning.
- `$merge_dangerously` bypasses the identified guard, not the denylist.

### Concurrency

- Kafka is keyed `token:distinct_id`, so an anonymous id and its `identify` can
  land on different workers.
- Merges are therefore a resumable **saga** with sorted `SELECT … FOR UPDATE`
  row locks.
- Above about 5,000 events/min for one distinct_id, events go to an overflow
  path that skips person processing.

### Query side ("persons on events")

- `person_id` is stamped on events at ingest. `distinct_id` is never rewritten.
- `person_distinct_id_overrides` holds only mappings that changed after events
  were written. Queries left-join it.
- A squash job (`ALTER TABLE … UPDATE person_id = dictGet(…)`) folds the
  overrides into events, then deletes them.
- The stated reason: joining every query to the full mapping table dominated
  query cost (3–5× typical, 400× outliers).

### Split

- Moves chosen ids onto new persons.
- Past events may stay merged, split, or land in between; there is no
  guarantee.

### Personless events

- The JavaScript SDK default writes no person row until identification.
- Later events get an override.
- Billed up to 4× cheaper.

### Lessons recorded

- **Mapping-table layout:** `person_distinct_id` to `person_distinct_id2` gave a
  10× lookup speedup.
- **Distinct-id reuse:** reuse after a hard delete broke version ordering, so
  they moved to **tombstones, not deletes**.
- **Persons Postgres outage (Nov 2025):** the persons database ran out of TOAST
  OIDs and ingestion lagged up to two days. Oversized property documents are
  now trimmed instead of refused.
- **Merges inside persons-on-events:** PoE v1 double-counted merged users until
  overrides and squash existed.

## 3. What the field agrees on

1. **Deterministic matching only** for product analytics. Probabilistic
   matching (Splink, Zingg) belongs to master-data matching. On event identity
   it produces transitive mega-clusters that no funnel can explain.
2. **Anonymous → known is the legal merge; known + known is not.**
   - Mixpanel removed `$merge`.
   - Amplitude never merges user ids.
   - Snowplow forks.
   - Segment demotes.
   - PostHog refuses, with a dangerous escape hatch.
3. **One stable survivor:** the oldest profile (Segment, Snowplow), the
   earliest anchor (RudderStack), or the customer's user id (Mixpanel, Heap).
   Recomputed per-run ids are considered harmful as keys.
4. **Guards live in the graph:**
   - a sentinel denylist;
   - a cap on how many anonymous ids one person absorbs, ideally **rate-based**
     (Segment: 5 per window; Heap: 10 per month);
   - on conflict, fork or demote, never average.
5. **Undo is rare.** Real repair is "rebuild from the raw edges under new rules"
   (RudderStack rebase); otherwise the systems only prevent further damage.
6. **Append-only merge log plus a mapping join**, with an id stamped on events
   for speed and a small corrections table folded in periodically (PostHog's
   squash, Snowplow's merge events).

## 4. Our design against that

| Axis | Ours (option B) | Field |
|---|---|---|
| Matching | deterministic links | same |
| Survivor | older group keeps its id; new groups take the anonymous side's id | same as Segment/Snowplow; PostHog's survivor is effectively the same in the anonymous → login flow |
| Default person id | `person:<distinct_id>` for never-linked ids (no row, no lookup) | same idea as PostHog's UUIDv5 + personless default |
| Known + known | refused (409, parked) unless `force` | consensus; PostHog keeps `$merge_dangerously` |
| Denylist | 17 values, case-insensitive after trim | PostHog's list is broader (quoted forms, `not_authenticated`, `$posthog_cookieless`, whitespace-only) |
| Caps | total group size (1,000) | PostHog: 10,000 move limit; Segment/Heap: **rate caps on anonymous ids** |
| Ordering | one ordered shard per team; a single materializer applies facts in commit order | PostHog: per-distinct_id partitions plus saga and locks |
| Log | append-only, write-once facts; exact rebuild from facts | RudderStack rebase and Snowplow merge events are the closest |
| Undo | per-link unmerge; the group is recomputed; **retroactive** (queries map through overrides) | stronger than everyone surveyed (PostHog's split leaves history unspecified; most have none) |
| Query attribution | full overrides joined per query (inline) | PostHog: stamp at ingest + small override delta + squash |
| Properties | not built | PostHog: ingestion-order LWW; Segment: latest update |

**Ahead of the field:**

- exact rebuild from an append-only log;
- precise, retroactive unmerge;
- no person rows for anonymous-only ids.

**Behind it:**

- query-side scale (the inline overrides);
- guard breadth (no rate cap, a smaller denylist);
- no properties.

## 5. Limitations, re-examined with the research

Ordered by impact; each has a recommended fix.

**L1. Inline overrides do not scale.** This is the real ceiling.

- Today every member of every linked group, the founder included, is an
  override row sent with each query. With anonymous-then-login users that is
  about 2× the number of identified users.
- *Fix, following PostHog's proven path:*
  1. **Drop self rows now.** The founder maps to itself, which the
     `COALESCE(…, 'person:' || distinct_id)` default already covers, so
     overrides become only the *moved* ids. Trivial.
  2. **Stamp `person_id` at capture.** One identity point read per capture
     batch, cacheable per isolate. Events of unmerged ids need nothing.
  3. **Query with an override delta.** The effective id becomes
     `COALESCE(override[distinct_id], stamped person_id)`, and the override
     delta holds only ids re-pointed *after* their events were stamped.
  4. **Squash during layout compaction.** The Rust `Rewrite` already rewrites
     every file. Give it the delta and let it rewrite `person_id`; after the
     commit, overrides older than the squash cut can be dropped. Option B
     makes this safe: a surviving id never changes, so folded values only go
     stale through a later merge or unmerge, which the delta covers.
- Ship 1 now, and 2–4 together.

**L2. Erasure (GDPR) versus append-only facts.**

- PostHog uses tombstones plus a version. The field has no clean answer for
  logs.
- *Fix:* a `forget` fact makes the materializer drop the group's derived state
  and park all of its pairs. A separate admin purge then physically rewrites
  the team's identity facts (minus the forgotten ids), resets the cursor, and
  rebuilds. Exact rebuild makes this well defined. Events and Iceberg files
  need their own purge path, which doesn't exist yet.

**L3. Guards are narrower than the field.**

- *Fix:*
  - Adopt PostHog's full denylist, including quoted forms, whitespace-only and
    `not_authenticated`.
  - Add a **rate cap**: at most N anonymous ids attached to one person per
    window, as Heap (10/month) and Segment (5/window) do. Excess links are
    parked with reason `rate`, which keeps the cap deterministic in log order.
  - Keep `force` **admin-only**, since the field mostly removed it.
  - Make the identified guard **directional** like PostHog's (refuse when the
    anonymous side is already identified), or keep our symmetric rule. Both
    are coherent; ours is stricter.

**L4. Concurrent operations on one pair.** Two writers can allocate the same
`gen`.

- *Fix:* append the request id to the fact key (`…\0<gen>\0<rid>`). Facts then
  never collide, both survive and apply in commit order, and rebuild equality
  holds unconditionally. Trivial.

**L5. Merges are not read-your-writes** (seen after about 0.2 s here).

- *Fix:* at query time, read the team's identity facts above the materializer
  watermark (unflushed included) and apply them with `applyFacts` on a
  read-only overlay. This is the same code path, so it can't diverge.
- PostHog doesn't offer this either: it reads the persons Postgres. Low
  priority unless funnels right after `identify` matter.

**L6. Person properties.** Not built. Target semantics, better than PostHog's
ingestion order:

- `$set`: the latest by **event timestamp**;
- `$set_once`: the earliest by event timestamp;
- both stored per distinct_id with timestamps;
- a person's properties are the merge across the group, so the result is
  independent of merge order and survives unmerge.

PostHog's write-up warns that property documents grow, and their November 2025
outage came from large JSONB: cap document size.

**L7. Hot team shard.**

- One ordered shard per team bounds a huge team's identity write rate to one
  Durable Object.
- PostHog avoids a global order but pays with sagas and locks. Our identify
  traffic is far below event traffic, so measure before splitting.
- If needed, mirror PostHog's per-id overflow: skip identity processing for
  one runaway distinct_id, without dropping events.

**L8. Smaller costs:**

- flush-on-poke adds small flushes;
- facts grow at about 100 bytes per operation, forever (bounded by L2's purge);
- an unmerge costs O(group links), bounded by the cap.

## 6. Recommended order

1. L1 step 1 (no self rows), L4 (request-id fact keys), L3 (denylist and rate
   cap, admin-only force): small, no model change.
2. L1 steps 2–4: stamp `person_id` at capture, override delta, squash in Rust
   compaction. The scale fix, worth a design pass first.
3. L6 person properties, timestamped.
4. L2 erasure (`forget` plus purge, together with event erasure).
5. L5 and L7 only if measurements ask for them.
