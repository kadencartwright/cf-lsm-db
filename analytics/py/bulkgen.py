"""Bulk-generate N events straight into an Iceberg table (bypassing the engine), in sorted chunks.
args: <table> <n_events> [chunk=2000000]"""
import json, sys, time
import numpy as np
import pyarrow as pa
from common import ARROW, table
from gen import batch

name, n = sys.argv[1], int(sys.argv[2])
chunk = int(sys.argv[3]) if len(sys.argv) > 3 else 2_000_000
t = table(name)
rng = np.random.default_rng(42)
done, t0 = 0, time.time()
# Realistic-ish property payloads: random tokens/ids/numbers (not a compressible 'x' pad).
VOCAB = np.array([f"{w}{i}" for i, w in enumerate(["campaign", "feature_flag", "variant", "plan", "ref", "utm_source", "button", "form", "page", "query"] * 100)])

while done < n:
    m = min(chunk, n - done)
    b = batch(rng, m, seq_base=done)
    toks = VOCAB[rng.integers(0, len(VOCAB), (m, 6))]
    nums = rng.integers(0, 10**9, (m, 3))
    hexes = rng.integers(0, 2**63, (m, 2))
    props = [json.dumps({"$lib": "web", "$lib_version": "1.180.0", "$screen_width": int(nums[i, 0] % 3000), "$referrer": f"https://ref.example/{toks[i, 0]}/{hexes[i, 0]:x}",
                         "flags": list(toks[i, 1:4]), "query": f"{toks[i, 4]} {toks[i, 5]}", "value": int(nums[i, 1]), "$insert_id": f"{hexes[i, 1]:016x}", "duration_ms": int(nums[i, 2] % 60000)}) for i in range(m)]
    tbl = pa.table({
        "uuid": pa.array(b["uuid"]), "team_id": pa.array(b["team_id"], pa.int32()), "event": pa.array(b["event"]),
        "distinct_id": pa.array(b["distinct_id"]), "timestamp": pa.array(b["timestamp_us"], pa.timestamp("us", tz="UTC")),
        "session_id": pa.array(b["session_id"]), "browser": pa.array(b["browser"]), "os": pa.array(b["os"]),
        "country": pa.array(b["country"]), "current_url": pa.array(b["current_url"]), "properties": pa.array(props),
        "_shard": pa.array(np.zeros(m, np.int32)), "_seq": pa.array(np.arange(done, done + m, dtype=np.int64)),
    }, schema=ARROW).sort_by([("team_id", "ascending"), ("timestamp", "ascending")])
    t.append(tbl)
    t = table(name)
    done += m
    print(json.dumps({"written": done, "s": round(time.time() - t0, 1)}), flush=True)
