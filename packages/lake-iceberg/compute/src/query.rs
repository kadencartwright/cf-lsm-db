//! SQL over named sources: Parquet files (pruned by footer statistics) and/or
//! NDJSON rows (e.g. an unexported database tail), unioned per source.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::json::ReaderBuilder;
use datafusion::arrow::json::writer::LineDelimitedWriter;
use datafusion::catalog::MemTable;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::*;
use futures::StreamExt;
use object_store::ObjectStore;
use tokio::sync::mpsc;
use url::Url;

use crate::pb::{QueryChunk, QueryRequest, QueryStats};
use crate::schema::{self, IceField};
use crate::store::{split_uri, Counters, Counting, Stores};

/// A session whose object stores (one per bucket in `uris`) count this request's I/O.
pub fn session<'a>(stores: &Stores, counters: &Arc<Counters>, uris: impl Iterator<Item = &'a String>, sizes: &[(String, u64)]) -> Result<SessionContext, String> {
    let mut cfg = SessionConfig::new();
    // DataFusion defaults target_partitions to the core count, which is also how many
    // Parquet byte ranges it fetches at once. Scans here wait on object-store latency,
    // not CPU: on 2 vCPU, 16 partitions made every query 2-4x faster (engine-compare).
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2);
    let n = std::env::var("TARGET_PARTITIONS").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or((8 * cores).max(16));
    cfg = cfg.with_target_partitions(n);
    // Plain Utf8 (not Utf8View) so Parquet and NDJSON sources share one schema.
    cfg.options_mut().execution.parquet.schema_force_view_types = false;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    // DataFusion's default footer prefetch (512 KiB) reads most of a small file just to
    // find its footer; 64 KiB covers our footers + page indexes in one GET.
    cfg.options_mut().execution.parquet.metadata_size_hint =
        Some(std::env::var("PARQUET_METADATA_SIZE_HINT").ok().and_then(|v| v.parse().ok()).unwrap_or(64 << 10));
    let mut rt = RuntimeEnvBuilder::new();
    if let Some(mb) = std::env::var("MEMORY_LIMIT_MB").ok().and_then(|v| v.parse::<usize>().ok()) {
        rt = rt.with_memory_limit(mb << 20, 1.0);
    }
    let ctx = SessionContext::new_with_config_rt(cfg, rt.build_arc().map_err(|e| e.to_string())?);
    ctx.register_udf(crate::json::json_str());
    ctx.register_udf(crate::json::json_num());
    let mut seen = HashSet::new();
    for u in uris {
        let (bucket, _) = split_uri(&format!("{}/x", u.trim_end_matches('/')))?;
        if seen.insert(bucket.clone()) {
            let mut known = HashMap::new();
            for (uri, size) in sizes {
                let (b, k) = split_uri(uri)?;
                if b == bucket {
                    known.insert(object_store::path::Path::from(k.as_str()), *size);
                }
            }
            let s: Arc<dyn ObjectStore> = Arc::new(Counting::new(stores.bucket(&bucket)?, counters.clone(), known));
            ctx.register_object_store(&Url::parse(&format!("s3://{bucket}")).map_err(|e| e.to_string())?, s);
        }
    }
    Ok(ctx)
}

pub fn registered(ctx: &SessionContext, bucket: &str) -> Result<Arc<dyn ObjectStore>, String> {
    let u = datafusion::execution::object_store::ObjectStoreUrl::parse(format!("s3://{bucket}")).map_err(|e| e.to_string())?;
    ctx.runtime_env().object_store(u).map_err(|e| e.to_string())
}

/// (uri, size) pairs for the paths whose size the caller supplied.
pub fn sized<'a>(it: impl Iterator<Item = (&'a String, Option<&'a u64>)>) -> Vec<(String, u64)> {
    it.filter_map(|(p, s)| s.map(|s| (p.clone(), *s))).collect()
}

/// Project/cast a DataFrame to exactly the Iceberg schema's columns and types.
pub fn casted(df: DataFrame, fields: &[IceField]) -> Result<DataFrame, String> {
    let exprs: Vec<Expr> = fields.iter().map(|f| cast(col(format!("\"{}\"", f.name)), schema::arrow_type(f.ty)).alias(&f.name)).collect();
    df.select(exprs).map_err(|e| e.to_string())
}

/// The schema without field or schema metadata.
fn plain(s: &datafusion::arrow::datatypes::SchemaRef) -> datafusion::arrow::datatypes::Schema {
    datafusion::arrow::datatypes::Schema::new(s.fields().iter().map(|f| f.as_ref().clone().with_metadata(HashMap::new())).collect::<Vec<_>>())
}

/// Register `name` as the union of its Parquet files and NDJSON rows, cast to the
/// Iceberg schema.
pub async fn register_source(ctx: &SessionContext, name: &str, fields: &[IceField], parquet_paths: &[String], ndjson: &[u8]) -> Result<(), String> {
    // Query-side schemas carry no field metadata: Parquet fields arrive with
    // PARQUET:field_id and DataFusion 56 can then disagree between the logical and
    // physical plan (aliased columns in UNION ALL over many files fail to plan).
    // Field ids only matter when writing (rewrite.rs writes with arrow_schema).
    let target = plain(&schema::arrow_schema(fields));
    let mut parts: Vec<DataFrame> = Vec::new();
    if !parquet_paths.is_empty() {
        let df = ctx.read_parquet(parquet_paths.to_vec(), ParquetReadOptions::default().schema(&target)).await.map_err(|e| e.to_string())?;
        parts.push(casted(df, fields)?);
    }
    if !ndjson.is_empty() || parts.is_empty() {
        let reader = ReaderBuilder::new(Arc::new(target.clone())).build(std::io::Cursor::new(ndjson.to_vec())).map_err(|e| e.to_string())?;
        let batches = reader.collect::<Result<Vec<_>, _>>().map_err(|e| format!("source {name} ndjson: {e}"))?;
        let mem = MemTable::try_new(Arc::new(target.clone()), vec![batches]).map_err(|e| e.to_string())?;
        parts.push(casted(ctx.read_table(Arc::new(mem)).map_err(|e| e.to_string())?, fields)?);
    }
    let mut it = parts.into_iter();
    let mut df = it.next().unwrap();
    for p in it {
        df = df.union(p).map_err(|e| e.to_string())?;
    }
    ctx.register_table(name, df.into_view()).map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn run(stores: Arc<Stores>, req: QueryRequest, tx: mpsc::Sender<Result<QueryChunk, tonic::Status>>) -> Result<(), String> {
    let t0 = Instant::now();
    let counters = Arc::new(Counters::default());
    let sizes = sized(req.sources.iter().flat_map(|s| s.parquet_paths.iter().zip(s.parquet_sizes.iter().map(Some).chain(std::iter::repeat(None)))));
    let ctx = session(&stores, &counters, req.sources.iter().flat_map(|s| s.parquet_paths.iter()), &sizes)?;
    for s in &req.sources {
        register_source(&ctx, &s.name, &schema::parse(&s.iceberg_schema_json)?, &s.parquet_paths, &s.ndjson).await?;
    }
    for st in &req.setup {
        ctx.sql(st).await.map_err(|e| format!("setup: {e}"))?.collect().await.map_err(|e| format!("setup: {e}"))?;
    }
    let df = ctx.sql(&req.sql).await.map_err(|e| e.to_string())?;
    let columns: Vec<String> = df.schema().fields().iter().map(|f| f.name().clone()).collect();
    let plan = df.create_physical_plan().await.map_err(|e| e.to_string())?;
    let mut stream = execute_stream(plan.clone(), ctx.task_ctx()).map_err(|e| e.to_string())?;
    let mut rows = 0u64;
    let mut first = true;
    while let Some(b) = stream.next().await {
        let b = b.map_err(|e| e.to_string())?;
        rows += b.num_rows() as u64;
        let mut w = LineDelimitedWriter::new(Vec::new());
        w.write(&b).map_err(|e| e.to_string())?;
        w.finish().map_err(|e| e.to_string())?;
        let chunk = QueryChunk { columns: if first { columns.clone() } else { vec![] }, ndjson: w.into_inner(), stats: None };
        first = false;
        if tx.send(Ok(chunk)).await.is_err() {
            return Ok(()); // client went away
        }
    }
    let (pruned, matched) = row_group_metrics(&plan);
    let stats = QueryStats { rows, io: Some(counters.snapshot()), ms: t0.elapsed().as_secs_f64() * 1000.0, row_groups_pruned: pruned, row_groups_matched: matched };
    let _ = tx.send(Ok(QueryChunk { columns: if first { columns } else { vec![] }, ndjson: vec![], stats: Some(stats) })).await;
    Ok(())
}

/// Sum Parquet row-group pruning metrics over the executed plan.
fn row_group_metrics(plan: &Arc<dyn ExecutionPlan>) -> (u64, u64) {
    let (mut pruned, mut matched) = (0u64, 0u64);
    let mut stack = vec![plan.clone()];
    while let Some(p) = stack.pop() {
        if let Some(m) = p.metrics() {
            for metric in m.iter() {
                if let MetricValue::PruningMetrics { name, pruning_metrics } = metric.value() {
                    if name == "row_groups_pruned_statistics" {
                        pruned += pruning_metrics.pruned() as u64;
                        matched += pruning_metrics.matched() as u64;
                    }
                }
            }
        }
        stack.extend(p.children().into_iter().cloned());
    }
    (pruned, matched)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::parquet::arrow::ArrowWriter;

    const EVENTS: &str = r#"{"type":"struct","fields":[{"id":1,"name":"uuid","required":true,"type":"string"},{"id":2,"name":"team_id","required":true,"type":"int"},{"id":3,"name":"event","required":true,"type":"string"},{"id":4,"name":"distinct_id","required":true,"type":"string"},{"id":5,"name":"timestamp","required":true,"type":"timestamptz"},{"id":6,"name":"session_id","required":false,"type":"string"},{"id":7,"name":"browser","required":false,"type":"string"},{"id":11,"name":"properties","required":false,"type":"string"},{"id":12,"name":"_shard","required":true,"type":"int"},{"id":13,"name":"_seq","required":true,"type":"long"}]}"#;
    const OVERRIDES: &str = r#"{"type":"struct","fields":[{"id":1,"name":"distinct_id","required":true,"type":"string"},{"id":2,"name":"person_id","required":true,"type":"string"}]}"#;

    fn rows(n: i64, base: i64) -> String {
        (0..n)
            .map(|i| {
                let k = base + i;
                format!(
                    r#"{{"uuid":"u{k}","team_id":1,"event":"{}","distinct_id":"d{}","timestamp":{},"session_id":"s{}","browser":"b{}","properties":"{{\"revenue_cents\":{}}}","_shard":0,"_seq":{k}}}"#,
                    if k % 2 == 0 { "order_completed" } else { "$pageview" },
                    k % 3,
                    1_794_960_000_000_000i64 + k * 3_600_000_000,
                    k % 4,
                    k % 2,
                    k * 100
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Cold Parquet files carry Iceberg field ids as field metadata. The shape of a
    /// fresh query (cold ∪ tail, LEFT JOIN overrides) with aliased columns in UNION
    /// ALL branches, and CREATE TABLE AS over it, must plan and run.
    #[tokio::test]
    async fn insight_sql_over_parquet_and_ndjson() {
        let fields = schema::parse(EVENTS).unwrap();
        let target = schema::arrow_schema(&fields);
        let dir = std::env::temp_dir().join(format!("lc-meta-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.parquet");
        let batch = ReaderBuilder::new(target.clone()).build(std::io::Cursor::new(rows(10, 0))).unwrap().next().unwrap().unwrap();
        let mut w = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), target, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let ctx = session(&Stores::new(crate::store::S3Config::from_env()), &Arc::new(Counters::default()), std::iter::empty(), &[]).unwrap();
        register_source(&ctx, "cold_events", &fields, &[path.to_string_lossy().into_owned()], &[]).await.unwrap();
        register_source(&ctx, "tail_events", &fields, &[], rows(5, 10).as_bytes()).await.unwrap();
        register_source(&ctx, "person_overrides", &schema::parse(OVERRIDES).unwrap(), &[], br#"{"distinct_id":"d1","person_id":"P"}"#).await.unwrap();
        let run = |sql: &'static str| {
            let ctx = ctx.clone();
            async move { ctx.sql(sql).await?.collect().await }
        };
        run("CREATE VIEW events AS SELECT e.*, COALESCE(o.person_id, 'person:' || e.distinct_id) AS person_id FROM (SELECT * FROM cold_events WHERE team_id = 1 AND _shard = 0 AND _seq <= 100 UNION ALL SELECT * FROM tail_events WHERE _seq > 9 AND _seq <= 100) e LEFT JOIN person_overrides o ON e.distinct_id = o.distinct_id").await.unwrap();
        let trends = run("WITH e AS (
            SELECT 0 AS s, timestamp AS ts, person_id, session_id, CAST(NULL AS DOUBLE) AS x, '' AS b FROM events WHERE timestamp >= to_timestamp_micros(1794960000000000) AND event = 'order_completed'
            UNION ALL SELECT 1 AS s, timestamp AS ts, person_id, session_id, json_num(properties, 'revenue_cents') AS x, '' AS b FROM events WHERE timestamp >= to_timestamp_micros(1794960000000000) AND event = 'order_completed'
            UNION ALL SELECT 2 AS s, timestamp AS ts, person_id, session_id, CAST(NULL AS DOUBLE) AS x, '' AS b FROM events WHERE timestamp >= to_timestamp_micros(1794960000000000) AND TRUE)
          SELECT e.s, date_trunc('day', e.ts) AS t, '' AS bk, count(*) AS c, count(DISTINCT e.person_id) AS up, count(DISTINCT e.session_id) AS us, sum(e.x) AS su
          FROM e GROUP BY GROUPING SETS ((e.s, date_trunc('day', e.ts)), (e.s))")
        .await;
        let funnel = run("CREATE TABLE f AS SELECT person_id AS p, timestamp AS ts, browser AS b, (event = 'order_completed') AS c1 FROM events WHERE timestamp >= to_timestamp_micros(1794960000000000)").await;
        std::fs::remove_dir_all(&dir).ok();
        let trends = trends.unwrap();
        let view = ctx.table("events").await.unwrap();
        assert!(view.schema().fields().iter().all(|f| f.metadata().is_empty()), "query-side fields carry no metadata");
        assert_eq!(trends.iter().map(|b| b.num_rows()).sum::<usize>(), 3 + 3);
        funnel.unwrap();
    }
}
