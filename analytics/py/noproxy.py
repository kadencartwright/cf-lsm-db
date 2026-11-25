import duckdb, time
con = duckdb.connect(); con.execute("LOAD httpfs; LOAD iceberg; LOAD avro; SET threads TO 8")
for o in ("SET enable_external_file_cache = false","SET parquet_metadata_cache = false"): con.execute(o)
con.execute("CREATE SECRET s3 (TYPE S3, KEY_ID 'slatelocal', SECRET 'slatelocalsecret', ENDPOINT 'slate-an-rustfs:9000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')")
con.execute("ATTACH 'warehouse' AS lake (TYPE ICEBERG, ENDPOINT 'http://slate-an-catalog:8181', AUTHORIZATION_TYPE 'none')")
end = con.execute("SELECT max(timestamp) FROM lake.analytics.events_100m_r").fetchone()[0]
for team in (1, 50):
  for days in (30, 7):
    t0=time.perf_counter(); con.execute(f"SELECT date_trunc('day', timestamp), count(*) FROM lake.analytics.events_100m_r WHERE team_id={team} AND event='$pageview' AND timestamp >= TIMESTAMPTZ '{end}' - INTERVAL {days} DAY GROUP BY 1").fetchall(); print(team, days, round((time.perf_counter()-t0)*1000), "ms (no proxy)", flush=True)
