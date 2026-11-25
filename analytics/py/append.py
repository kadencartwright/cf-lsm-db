"""Exactly-once append of one shard seq range to an Iceberg table.

stdin: NDJSON rows. args: <table> <shard> <seq_from> <seq_to>
Idempotency: a snapshot whose summary carries slate.shard == shard and
slate.seq_to >= seq_to means the range is already committed -> no-op.
Contiguity: the shard's last committed seq_to must be seq_from - 1.
Concurrency: PyIceberg's append commits with an assert-current-snapshot
requirement; a concurrent commit fails ours (CommitFailedException), and we
re-check before retrying, so a duplicate exporter can never double-append.
"""
import json, sys, time
import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException
from common import ARROW, table

name, shard, seq_from, seq_to = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
REBASE = "--rebase" in sys.argv  # leave PyIceberg's automatic rebase-and-retry ON (relies on the catalog's server-side guard)


def committed(t):
    # The slate catalog maintains slate.export.shard.<n>; fall back to scanning snapshot summaries.
    last = int(t.properties.get(f"slate.export.shard.{shard}", 0))
    snap = None
    for s in t.snapshots():
        p = s.summary.additional_properties if s.summary else {}
        if p.get("slate.shard") == str(shard):
            hi = int(p["slate.seq_to"])
            if hi > last:
                last, snap = hi, s.snapshot_id
    return last, snap


rows = [json.loads(l) for l in sys.stdin if l.strip()]
cols = {f.name: [] for f in ARROW}
for r in rows:
    for k in cols:
        cols[k].append(r.get(k))
cols["timestamp"] = [v * 1000 for v in cols["timestamp"]]  # ms -> us
tbl = pa.table({k: pa.array(v, type=ARROW.field(k).type) for k, v in cols.items()}, schema=ARROW)
tbl = tbl.sort_by([("team_id", "ascending"), ("timestamp", "ascending")])
t0 = time.time()
for attempt in range(20):
    t = table(name, rebase=REBASE)
    last, snap = committed(t)
    if last >= seq_to:
        print(json.dumps({"status": "already-committed", "snapshotId": str(snap), "rows": 0, "attempts": attempt + 1}))
        sys.exit(0)
    if last != seq_from - 1:
        print(json.dumps({"status": "gap", "lastCommitted": last, "seqFrom": seq_from}))
        sys.exit(2)
    try:
        with t.transaction() as tx:
            tx.append(tbl, snapshot_properties={"slate.shard": str(shard), "slate.seq_from": str(seq_from), "slate.seq_to": str(seq_to)})
        t = table(name)
        _, snap = committed(t)
        print(json.dumps({"status": "committed", "snapshotId": str(snap), "rows": tbl.num_rows, "attempts": attempt + 1, "ms": int((time.time() - t0) * 1000)}))
        sys.exit(0)
    except CommitFailedException as e:
        if "already committed" in str(e):
            t = table(name, rebase=REBASE)
            print(json.dumps({"status": "already-committed", "snapshotId": str(committed(t)[1]), "rows": 0, "attempts": attempt + 1, "rejectedBy": "catalog-guard"}))
            sys.exit(0)
        time.sleep(0.05 * (attempt + 1))
print(json.dumps({"status": "gave-up"}))
sys.exit(3)
