"""Run analytics queries with DuckDB over the Iceberg table, counting S3 traffic
through an in-process proxy. args: <table> [repeat=3]  -> JSON lines."""
import http.client, json, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import duckdb

UP = os.environ.get("S3_HOSTPORT", "slate-an-rustfs:9000")
STATS = {"requests": 0, "gets": 0, "bytes": 0}
LOCK = threading.Lock()
TL = threading.local()


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _fwd(self):
        body = self.rfile.read(int(self.headers.get("content-length") or 0))
        # Reuse one upstream keep-alive connection per proxy thread (avoids ephemeral-port exhaustion).
        for attempt in range(2):
            c = getattr(TL, "conn", None)
            if c is None:
                c = TL.conn = http.client.HTTPConnection(UP, timeout=120)
            try:
                c.request(self.command, self.path, body=body or None, headers={k: v for k, v in self.headers.items()})
                r = c.getresponse()
                data = r.read()
                break
            except (http.client.HTTPException, OSError):
                c.close()
                TL.conn = None
                if attempt:
                    raise
        with LOCK:
            STATS["requests"] += 1
            STATS["gets"] += self.command == "GET"
            STATS["bytes"] += len(data)
        self.send_response(r.status)
        for k, v in r.getheaders():
            if k.lower() not in ("transfer-encoding", "connection", "content-length"):
                self.send_header(k, v)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = _fwd


srv = ThreadingHTTPServer(("127.0.0.1", 9100), Proxy)
threading.Thread(target=srv.serve_forever, daemon=True).start()

name = sys.argv[1]
repeat = int(sys.argv[2]) if len(sys.argv) > 2 else 3
con = duckdb.connect()
con.execute("LOAD httpfs; LOAD iceberg; LOAD avro;")
con.execute("SET threads TO 8;")
# Measure real object-store traffic: no cross-query file/metadata caching.
for opt in ("SET enable_external_file_cache = false", "SET parquet_metadata_cache = false", "SET enable_http_metadata_cache = false"):
    try:
        con.execute(opt)
    except Exception:
        pass
con.execute("CREATE SECRET s3 (TYPE S3, KEY_ID 'slatelocal', SECRET 'slatelocalsecret', ENDPOINT '127.0.0.1:9100', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')")
CAT = os.environ.get("CATALOG_URI", "http://slate-an-catalog:8181")
con.execute(f"CREATE SECRET cat (TYPE ICEBERG, CLIENT_ID 'analyst', CLIENT_SECRET 'analyst-secret', OAUTH2_SERVER_URI '{CAT}/v1/oauth/tokens')")
# ACCESS_DELEGATION_MODE none: use our S3 secret (through the counting proxy), not vended credentials.
con.execute(f"ATTACH 'warehouse' AS lake (TYPE ICEBERG, ENDPOINT '{CAT}', SECRET cat, ACCESS_DELEGATION_MODE 'none')")
T = f"lake.analytics.{name}"
total = con.execute(f"SELECT count(*), min(timestamp), max(timestamp) FROM {T}").fetchone()
teams = con.execute(f"SELECT team_id, count(*) c FROM {T} GROUP BY 1 ORDER BY c DESC").fetchall()
big, median = teams[0], teams[len(teams) // 2]
end = total[2]
Q = {
    "trends_pageviews_daily_30d": f"""SELECT date_trunc('day', timestamp) d, count(*) FROM {T}
        WHERE team_id = $team AND event = '$pageview' AND timestamp >= TIMESTAMPTZ '{end}' - INTERVAL 30 DAY GROUP BY 1 ORDER BY 1""",
    "trends_pageviews_daily_7d": f"""SELECT date_trunc('day', timestamp) d, count(*) FROM {T}
        WHERE team_id = $team AND event = '$pageview' AND timestamp >= TIMESTAMPTZ '{end}' - INTERVAL 7 DAY GROUP BY 1 ORDER BY 1""",
    "unique_users_by_browser_30d": f"""SELECT browser, count(DISTINCT distinct_id) FROM {T}
        WHERE team_id = $team AND timestamp >= TIMESTAMPTZ '{end}' - INTERVAL 30 DAY GROUP BY 1 ORDER BY 2 DESC""",
    "funnel_3step_1h_30d": f"""WITH e AS (SELECT distinct_id, event, timestamp ts FROM {T}
          WHERE team_id = $team AND timestamp >= TIMESTAMPTZ '{end}' - INTERVAL 30 DAY AND event IN ('$pageview','signup_started','signup_completed')),
        s1 AS (SELECT distinct_id, min(ts) t1 FROM e WHERE event = '$pageview' GROUP BY 1),
        s2 AS (SELECT s1.distinct_id, t1, min(e.ts) t2 FROM s1 JOIN e USING (distinct_id) WHERE e.event = 'signup_started' AND e.ts > t1 AND e.ts <= t1 + INTERVAL 1 HOUR GROUP BY 1, 2),
        s3 AS (SELECT s2.distinct_id FROM s2 JOIN e USING (distinct_id) WHERE e.event = 'signup_completed' AND e.ts > t2 AND e.ts <= t1 + INTERVAL 1 HOUR GROUP BY 1)
        SELECT (SELECT count(*) FROM s1), (SELECT count(*) FROM s2), (SELECT count(*) FROM s3)""",
}
print(json.dumps({"setupS3": dict(STATS), "table": name, "rows": total[0], "teams": len(teams), "bigTeam": {"team": big[0], "events": big[1]}, "medianTeam": {"team": median[0], "events": median[1]}}), flush=True)
for team_label, (team, tev) in (("big", big), ("median", median)):
    for qn, sql in Q.items():
        sql = sql.replace("$team", str(team)).replace("'$pageview'", "'$pageview'")
        runs = []
        for i in range(repeat):
            with LOCK:
                b0, r0 = STATS["bytes"], STATS["requests"]
            t0 = time.perf_counter()
            res = con.execute(sql).fetchall()
            ms = (time.perf_counter() - t0) * 1000
            with LOCK:
                runs.append({"ms": round(ms, 1), "s3Bytes": STATS["bytes"] - b0, "s3Requests": STATS["requests"] - r0})
        print(json.dumps({"table": name, "team": team_label, "teamEvents": tev, "query": qn, "runs": runs, "resultRows": len(res), "sample": str(res[:3])[:200]}), flush=True)
