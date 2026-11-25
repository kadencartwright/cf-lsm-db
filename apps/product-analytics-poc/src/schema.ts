/**
 * Analytics POC data layout (application-owned; the DB and lake know nothing of it).
 *
 * DB keys (routing segment = text before the first "/", so a team's data is on one shard):
 *   ev:<team>/<ts:13>/<uuid>        event JSON (append-only; opt-in tail eviction after export)
 *   pid:<team>/edge/<a>\x00<b>      identity merge fact (grow-only, see identity.ts)
 * Iceberg: analytics.events, partitioned by day(timestamp), clustered by (team_id, timestamp).
 */
export const EVENT_PREFIX = "ev:";
export const eventKey = (team: number, tsMs: number, uuid: string) => `${EVENT_PREFIX}${team}/${String(tsMs).padStart(13, "0")}/${uuid}`;
export const teamEventPrefix = (team: number) => `${EVENT_PREFIX}${team}/`;
export const EXPORT_CURSOR = "iceberg-events";
export const NAMESPACE = "analytics";
export const TABLE = "events";

export const EVENTS_SCHEMA = {
  type: "struct",
  "schema-id": 0,
  fields: [
    { id: 1, name: "uuid", required: true, type: "string" },
    { id: 2, name: "team_id", required: true, type: "int" },
    { id: 3, name: "event", required: true, type: "string" },
    { id: 4, name: "distinct_id", required: true, type: "string" },
    { id: 5, name: "timestamp", required: true, type: "timestamptz" },
    { id: 6, name: "session_id", required: false, type: "string" },
    { id: 7, name: "browser", required: false, type: "string" },
    { id: 8, name: "os", required: false, type: "string" },
    { id: 9, name: "country", required: false, type: "string" },
    { id: 10, name: "current_url", required: false, type: "string" },
    { id: 11, name: "properties", required: false, type: "string" },
    { id: 12, name: "_shard", required: true, type: "int" },
    { id: 13, name: "_seq", required: true, type: "long" },
  ],
};
export const EVENTS_SPEC = { "spec-id": 0, fields: [{ "source-id": 5, "field-id": 1000, transform: "day", name: "day" }] };
export const EVENTS_PROPERTIES = {
  "write.parquet.compression-codec": "zstd",
  "write.metadata.delete-after-commit.enabled": "true",
  "write.metadata.previous-versions-max": "50",
  "history.expire.max-snapshot-age-ms": String(24 * 3600_000),
  "history.expire.min-snapshots-to-keep": "5",
};
/** Clustering within each day partition: team first, so file-level team_id bounds prune. */
export const EVENTS_SORT = ["team_id", "timestamp"];
