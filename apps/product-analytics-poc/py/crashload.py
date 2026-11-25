"""Concurrent exactly-once appends while the catalog process may be SIGKILLed.
args: <table> <worker> <ranges> ; each range = 10 rows, seq [r*10+1, r*10+10] on shard=<worker>.
Retries every range until the catalog says committed or already-committed. Prints JSON lines."""
import json, sys, time
import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException
from common import ARROW, table

name, worker, ranges = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
ts0 = 1_790_000_000_000_000


def rows(r):
    n = 10
    return pa.table({
        "uuid": [f"w{worker}-r{r}-{i}" for i in range(n)], "team_id": pa.array([worker] * n, pa.int32()), "event": ["e"] * n, "distinct_id": ["u"] * n,
        "timestamp": pa.array([ts0 + r * 1000 + i for i in range(n)], pa.timestamp("us", tz="UTC")), "session_id": [None] * n, "browser": [None] * n, "os": [None] * n,
        "country": [None] * n, "current_url": [None] * n, "properties": [None] * n, "_shard": pa.array([worker] * n, pa.int32()), "_seq": pa.array([r * 10 + i + 1 for i in range(n)], pa.int64()),
    }, schema=ARROW)


for r in range(ranges):
    lo, hi = r * 10 + 1, r * 10 + 10
    errors = 0
    while True:
        try:
            t = table(name)
            last = int(t.properties.get(f"slate.export.shard.{worker}", 0))
            if last >= hi:
                print(json.dumps({"w": worker, "r": r, "status": "already-committed", "errors": errors}), flush=True)
                break
            with t.transaction() as tx:
                tx.append(rows(r), snapshot_properties={"slate.shard": str(worker), "slate.seq_from": str(lo), "slate.seq_to": str(hi)})
            print(json.dumps({"w": worker, "r": r, "status": "committed", "errors": errors}), flush=True)
            break
        except CommitFailedException as e:
            if "already committed" in str(e):
                print(json.dumps({"w": worker, "r": r, "status": "already-committed", "errors": errors}), flush=True)
                break
            errors += 1
            time.sleep(0.05)
        except Exception as e:  # catalog down / connection reset / ambiguous outcome: retry the same range
            errors += 1
            time.sleep(0.2)
