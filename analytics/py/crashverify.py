"""Verify a crash-load table: every range exactly once, watermarks exact. args: <table> <workers> <ranges>"""
import json, sys
import pyarrow.compute as pc
from common import table

name, workers, ranges = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
t = table(name)
a = t.scan(selected_fields=("uuid", "_shard", "_seq")).to_arrow()
snaps = [s for s in t.snapshots() if s.summary and "slate.shard" in s.summary.additional_properties]
per = {}
for s in snaps:
    p = s.summary.additional_properties
    per.setdefault(p["slate.shard"], []).append((int(p["slate.seq_from"]), int(p["slate.seq_to"])))
ok = a.num_rows == workers * ranges * 10 and len(pc.unique(a["uuid"])) == a.num_rows
for w in range(workers):
    rs = sorted(per.get(str(w), []))
    ok &= rs == [(r * 10 + 1, r * 10 + 10) for r in range(ranges)]
    ok &= t.properties.get(f"slate.export.shard.{w}") == str(ranges * 10)
print(json.dumps({"rows": a.num_rows, "distinct": len(pc.unique(a["uuid"])), "expected": workers * ranges * 10, "snapshots": len(snaps), "expectedSnapshots": workers * ranges, "exactlyOnce": bool(ok)}))
