"""Emit N synthetic events as NDJSON (engine ingest input). args: <n> <seed>"""
import json, sys
import numpy as np
from gen import batch

n, seed = int(sys.argv[1]), int(sys.argv[2])
rng = np.random.default_rng(seed)
pad = "x" * 400
out = sys.stdout
done = 0
while done < n:
    m = min(200_000, n - done)
    b = batch(rng, m, seq_base=seed * 10**9 + done)
    for i in range(m):
        out.write(json.dumps({
            "uuid": b["uuid"][i], "team_id": int(b["team_id"][i]), "event": str(b["event"][i]), "distinct_id": str(b["distinct_id"][i]),
            "timestamp": int(b["timestamp_us"][i] // 1000), "session_id": str(b["session_id"][i]), "browser": str(b["browser"][i]),
            "os": str(b["os"][i]), "country": str(b["country"][i]), "current_url": str(b["current_url"][i]),
            "properties": json.dumps({"$lib": "web", "$screen_width": 1440, "plan": "pro", "pad": pad[: int(b["properties_size"][i])]}),
        }) + "\n")
    done += m
