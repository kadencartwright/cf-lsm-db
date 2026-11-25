# Identity merging: design (for review, not implemented)

**Status**

- This document comes before any code.
- **The person-id model is an open decision:** see
  [Decision: how person ids are chosen](#decision-how-person-ids-are-chosen).
- Everything else here (facts, guards, materializer, queries, API) is shared by
  all three options. Where an option changes a part, that is noted.

## Where it stands (`apps/product-analytics-poc/src/identity.ts`)

- **Facts:** links are stored as an unordered pair,
  `pid:<team>/edge/<min>\0<max>`. The set only grows, and retries are no-ops.
- **Resolution:** `resolve(team)` runs union-find over all of a team's links on
  every call. The canonical id is `person:` + the smallest `distinct_id` in the
  group.
- **Exposure:** only through `GET /analytics/v1/person`.

**Problems, in order of impact**

1. **Queries ignore identity.** Events keep their raw `distinct_id`, so
   "unique users" and funnels count devices, not people.
2. **Every lookup scans all of the team's links**, even to resolve one id.
3. **No guards.** One `identify("null", …)` or `identify("anonymous", …)`
   permanently collapses unrelated users into one person.
4. **Ids change more than they need to:** any smaller id joining a group
   renames the person.
5. **No unmerge.**
6. **No person properties** (`$set` / `$set_once`).

## Ordering we already get for free

- All of a team's identity facts share one routing segment (`pid:<team>`), so
  they live on one shard.
- That shard's single writer totally orders every fact by `seq`.

So "derived" here means **the canonical rule** ignores order, not that writes
are unordered. Convergence is automatic: whoever replays the facts in `seq`
order gets the same state.

## Proposed model

### Facts (the source of truth; everything else can be rebuilt from them)

| key | meaning | written by |
|---|---|---|
| `pid:<team>/edge/<a>\0<b>` (a < b) | a and b are the same person | `identify`, `alias`, `merge` |
| `pid:<team>/idf/<d>` | d is an *identified* id (a login, not a device) | `identify(anon → user)` marks `user` |
| `pid:<team>/edge/…` **deleted** | unmerge: the link is retracted | admin `unmerge` |

Unmerge is a plain delete of the link key. Within the team's shard, last
write per key wins by `seq`, so a link can be retracted and re-added
deterministically.

### Canonical id: see the decision below

The materializer below works with any of the three options. Only the rule that
picks a merged group's id changes.

### Materialization: an identity cursor, not union-find on read

- **What it is:** a per-shard identity materializer (a Durable Object, the same
  shape as `ExportCoordinator`). It consumes the `pid:` facts through a
  **DB consumer cursor** (`identity-materializer`), in `seq` order.
- **What it maintains (derived and rebuildable):**

  | key | value |
  |---|---|
  | `pov:<team>/<distinct_id>` | canonical id, **only for ids whose person ≠ themselves** (the overrides) |
  | `pmem:<team>/<canonical>/<distinct_id>` | membership index used to recompute one group |

- **Incremental step for one link (a, b):**
  1. Look up the canonical of each side: `pov` hit, or the id itself.
  2. If the canonicals are equal, there is nothing to do.
  3. Otherwise compute the new canonical over the union (min by rank, id) and
     rewrite `pov` and `pmem` for the members whose canonical changed.
  4. Write everything as one atomic batch, together with the cursor advance.
- **Retracted link:** recompute that one group from its edges (a bounded BFS
  over the group's links) and rewrite it.
- **Why this needs no coordination:**
  - writers only append facts, and there is a single consumer per shard;
  - if it crashes, it resumes from its cursor;
  - rebuilding from scratch means resetting the cursor to 0.
- **Cost:**
  - one link costs O(members whose canonical changed);
  - the guards cap the group size, so a merge is bounded;
  - resolution becomes one point read (`pov`) instead of a full scan.
- **Lag:** overrides trail the facts by the materializer's catch-up time. Its
  cursor position is the **identity watermark** (see Queries).

### Guards (checked in the Worker before a fact is written)

These are policies; it is the materializer that makes them hold.

| guard | default |
|---|---|
| denylist of junk ids (`null`, `undefined`, `anonymous`, `guest`, `0`, `[object Object]`, empty, all-whitespace, case-insensitive) | refuse with 400 |
| merging two groups that each contain an identified id | refuse (409) unless `force: true` |
| resulting group larger than `IDENTITY_MAX_GROUP` (default 1,000 ids) | refuse (409) |

The Worker evaluates the guards against the current overrides, which are
slightly stale, so two concurrent requests could each pass alone and violate a
guard together. The materializer is the final check:

- a link that would break a guard is **recorded but parked**: a
  `pid:<team>/parked/<pair>` marker, with no effect on groups;
- it is reported on a status route, never silently applied.

This keeps the write path coordination-free and the guards true.

### Queries (fresh queries in the Worker; SQL in lake-compute)

- **New source:** `person_overrides(distinct_id, person_id)`, the team's `pov`
  rows. It is sent like the tail rows.
- **New column on the `events` view:**
  `person_id = COALESCE(o.person_id, 'person:' || distinct_id)`.
- **Query changes:** "unique users" becomes `count(DISTINCT person_id)`, and
  funnels group by `person_id`.
- **Freshness contract:** the query reports the identity watermark next to the
  per-shard cuts. Facts newer than the watermark are not yet applied.
- **Size:** overrides cover only merged ids, which is small next to events.
  - When a team's overrides are too large to send inline (say > 200k rows),
    export them to an Iceberg table `analytics.person_overrides` with the
    existing exporter path (latest `seq` per `distinct_id` wins), and join it
    as a Parquet source.
  - I'd measure the inline path first.
- **Folding `person_id` into data files during compaction:** derived ids can
  change, so folded values go stale. It would only pay off with an
  `as_of_seq` column plus a join on overrides newer than that, which adds
  complexity. **Not proposed** unless the override join shows up as a cost.

### Person properties (sketch, separate step)

- **Facts:** `pprop:<team>/<distinct_id>/<key>`, each holding a value and the
  event timestamp.
- **Resolution:** at query time the person's properties are the merge across
  its group's members:
  - `$set`: last writer by event timestamp;
  - `$set_once`: first writer.
- Because this is computed from the group, it stays order-free and survives
  merges and unmerges.
- I'd do it only after the above.

## Decision: how person ids are chosen

What all three options share:

- the same facts, in the same per-shard order;
- the same overrides, and the same query integration.

They differ in **when** and **on what basis** a merged group's id is chosen.

### Option A: derived from membership (order-free)

- **Rule:** id = the minimum of the group's members by `(rank, distinct_id)`,
  where identified ids rank first.
- **Computed by:** the materializer, from membership alone.
- **Stability:** stable in the common case (devices joining one login). It
  changes when:
  - an anonymous-only group logs in;
  - two identified groups merge;
  - a smaller identified id joins later.
- **Unmerge:** recompute each side from its membership. Simplest of the three.
- **Rebuild:** any replay order gives the same result.

### Option B: stable, decided by the ordered log (recommended)

- **Rule:** when two groups merge, the **older group keeps its id**. "Older"
  means its first fact has the lower `seq`; ties are impossible within a shard.
  The losing group's members get overrides pointing to the winner. A new
  group's id is its first member's `distinct_id` (`person:<id>`).
- **Computed by:** the same single materializer per shard, applying facts in
  `seq` order. Writers still only append facts, so there is **no write-path
  coordination**.
- **Stability:** an id never changes once assigned, except when an unmerge
  splits the group: the side without the founding member gets a new id.
- **Unmerge:** replay the affected group's surviving facts in `seq` order (each
  fact's `seq` is the version the DB returns). The result is deterministic, but
  takes a little more work than in A.
- **Rebuild:** replaying the log from `seq` 0 reproduces every id exactly. This
  is deterministic, but depends on the log's order rather than on membership
  alone. That is fine, because the log is the source of truth and its order is
  fixed.
- **Cost vs A:**
  - the materializer must keep each group's founding `seq` (one field in
    `pmem`);
  - the person id no longer tells you "the smallest/identified member".

  If the identified id should be the visible name, keep that as a property
  (`$identified_id`), not as the key.

### Option C: stable, decided synchronously on the write path

- **Rule:** the same as B ("existing group wins"), but decided inside the
  `identify` request by a per-team identity Durable Object. It reads the
  current state, then writes the link and the overrides in one batch.
- **Stability:** the same as B.
- **What C gives that B doesn't:**
  - overrides are current the moment `identify` returns (no materializer lag);
  - guards are exact at write time (no parked links).
- **Cost:**
  - every `identify` is a DO round trip;
  - a hot team's identity traffic is serialized through one object;
  - two persistence paths (the DO's view and the DB) must stay consistent:
    crashes need the same idempotent-batch care as the exporter.

### Comparison

| | A: derived | **B: ordered log** | C: synchronous DO |
|---|---|---|---|
| Id changes after assignment | sometimes (see A) | only on unmerge (split side) | only on unmerge (split side) |
| Write-path cost | append fact | append fact | DO round trip + batch |
| Overrides freshness | materializer lag | materializer lag | immediate |
| Guards | Worker pre-check + parked links | Worker pre-check + parked links | exact |
| Unmerge | recompute from membership | replay group in `seq` order | replay or recompute in the DO |
| Rebuild from facts | yes, order-free | yes, deterministic replay | yes (same replay as B) |
| Matches PostHog's "person ids don't change" | partly | yes | yes |

**Recommendation: B.** It has the stability of C with the write path of A. The
materializer lag that B and C differ on is already surfaced as the identity
watermark, the same contract the export watermark uses. Choose C only if
`identify` must be visible to queries immediately; that can also be added to B
later, by having the query apply unmaterialized facts from the tail.

## API

| route | change |
|---|---|
| `POST /analytics/v1/identify` `{team, anon, user}` | link plus `idf/user`, with guards |
| `POST /analytics/v1/alias` `{team, a, b}` | link only (neither side marked identified) |
| `POST /analytics/v1/merge` `{team, a, b, force?}` | explicit merge; `force` allows two identified groups |
| `POST /analytics/v1/unmerge` `{team, a, b}` (admin) | delete the link; the materializer recomputes the group |
| `GET  /analytics/v1/person?team&distinct_id` | one `pov` point read (no scan), plus the identity watermark |
| `GET  /analytics/v1/identity/status` | materializer cursor, lag, parked links |

## Tests the implementation must pass

- **Replay equivalence:** any permutation of the same facts gives the same
  overrides (property test).
- **Incremental = rebuild:** the materializer's incremental result equals a
  from-scratch rebuild after random links and unmerges.
- **Stability:**
  - A: adding anonymous ids to an identified group never changes its id;
  - B/C: no merge ever changes an existing group's id;
  - B/C: a full replay reproduces every id.
- **Guards:**
  - denylisted ids refused;
  - identified-to-identified merges refused without `force`;
  - group-size cap held;
  - concurrent requests that slip past the Worker's check end up parked, never
    applied.
- **Crash safety:** a crash between writing the overrides and advancing the
  cursor converges (the batch is atomic, so a replay is a no-op).
- **Queries:**
  - `count(DISTINCT person_id)` equals the number of groups in the test data,
    before and after export and compaction;
  - the reported identity watermark is honoured.
- **Load:** a large team (for example 1M ids, 300k links) gets bounded
  per-link cost and point-read lookups.

## Rollout

1. Facts, guards and routes, plus the materializer and point-read `person`.
2. `person_id` in fresh queries, inline overrides.
3. Measure; add the Iceberg overrides table only if inline gets too big.
4. Person properties.

## Open questions for review

1. **Person-id model: A, B or C** (see the decision section). If A: is
   "identified first, then smallest" the right rule?
2. Should parked links be auto-applied when a guard later clears (for example,
   after an unmerge), or stay parked until an admin acts?
3. Is 1,000 ids a sensible default group cap?
4. Should `identify` be refused or parked when the anonymous side is already
   identified, given PostHog's "already identified" rule?
