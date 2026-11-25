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

pub async fn run(stores: Arc<Stores>, req: QueryRequest, tx: mpsc::Sender<Result<QueryChunk, tonic::Status>>) -> Result<(), String> {
    let t0 = Instant::now();
    let counters = Arc::new(Counters::default());
    let sizes = sized(req.sources.iter().flat_map(|s| s.parquet_paths.iter().zip(s.parquet_sizes.iter().map(Some).chain(std::iter::repeat(None)))));
    let ctx = session(&stores, &counters, req.sources.iter().flat_map(|s| s.parquet_paths.iter()), &sizes)?;
    for s in &req.sources {
        let fields = schema::parse(&s.iceberg_schema_json)?;
        let target = schema::arrow_schema(&fields);
        let mut parts: Vec<DataFrame> = Vec::new();
        if !s.parquet_paths.is_empty() {
            let df = ctx.read_parquet(s.parquet_paths.clone(), ParquetReadOptions::default()).await.map_err(|e| e.to_string())?;
            parts.push(casted(df, &fields)?);
        }
        if !s.ndjson.is_empty() || parts.is_empty() {
            let reader = ReaderBuilder::new(target.clone()).build(std::io::Cursor::new(s.ndjson.clone())).map_err(|e| e.to_string())?;
            let batches = reader.collect::<Result<Vec<_>, _>>().map_err(|e| format!("source {} ndjson: {e}", s.name))?;
            let mem = MemTable::try_new(target.clone(), vec![batches]).map_err(|e| e.to_string())?;
            parts.push(casted(ctx.read_table(Arc::new(mem)).map_err(|e| e.to_string())?, &fields)?);
        }
        let mut it = parts.into_iter();
        let mut df = it.next().unwrap();
        for p in it {
            df = df.union(p).map_err(|e| e.to_string())?;
        }
        ctx.register_table(s.name.as_str(), df.into_view()).map_err(|e| e.to_string())?;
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
