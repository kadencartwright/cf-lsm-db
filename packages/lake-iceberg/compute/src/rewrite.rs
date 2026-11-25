//! Rewrite: read Parquet files, sort, write right-sized Parquet files with
//! Iceberg field ids and metrics. Commits nothing (the caller owns metadata).
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::compute::cast;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::logical_expr::SortExpr;
use datafusion::prelude::*;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};

use crate::pb::{ColumnMetrics, DataFile, RewriteRequest, RewriteResponse};
use crate::query::{casted, session};
use crate::schema::{self, Acc, IceField};
use crate::store::{split_uri, Counters, Stores};

struct OpenFile {
    w: ArrowWriter<Vec<u8>>,
    rows: u64,
    acc: Vec<Acc>,
}

pub async fn rewrite(stores: &Stores, req: RewriteRequest) -> Result<RewriteResponse, String> {
    let t0 = Instant::now();
    if req.input_paths.is_empty() {
        return Err("no input files".into());
    }
    let fields = schema::parse(&req.iceberg_schema_json)?;
    let target = schema::arrow_schema(&fields);
    let counters = Arc::new(Counters::default());
    let (out_bucket, out_prefix) = split_uri(&format!("{}/x", req.output_dir.trim_end_matches('/')))?;
    let out_prefix = out_prefix.trim_end_matches("/x").to_string();
    let sizes = crate::query::sized(req.input_paths.iter().zip(req.input_sizes.iter().map(Some).chain(std::iter::repeat(None))));
    let ctx = session(stores, &counters, req.input_paths.iter().chain(std::iter::once(&req.output_dir)), &sizes)?;
    let out_store = crate::query::registered(&ctx, &out_bucket)?;

    let df = ctx.read_parquet(req.input_paths.clone(), ParquetReadOptions::default()).await.map_err(|e| e.to_string())?;
    let df = casted(df, &fields)?;
    let sort: Vec<SortExpr> = req.sort_by.iter().map(|c| col(format!("\"{c}\"")).sort(true, true)).collect();
    let df = if sort.is_empty() { df } else { df.sort(sort).map_err(|e| e.to_string())? };
    let mut stream = df.execute_stream().await.map_err(|e| e.to_string())?;

    let row_group = if req.row_group_rows == 0 { 16_384 } else { req.row_group_rows as usize };
    let max_rows = if req.max_rows_per_file == 0 { 1_000_000 } else { req.max_rows_per_file };
    let level = if req.zstd_level == 0 { 3 } else { req.zstd_level };
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level).map_err(|e| e.to_string())?))
        .set_max_row_group_row_count(Some(row_group))
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();

    let mut files = Vec::new();
    let mut rows_in = 0u64;
    let mut cur: Option<OpenFile> = None;
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| e.to_string())?;
        rows_in += batch.num_rows() as u64;
        let mut off = 0usize;
        while off < batch.num_rows() {
            let f = match cur.as_mut() {
                Some(f) => f,
                None => cur.insert(OpenFile {
                    w: ArrowWriter::try_new(Vec::new(), target.clone(), Some(props.clone())).map_err(|e| e.to_string())?,
                    rows: 0,
                    acc: vec![Acc::default(); fields.len()],
                }),
            };
            let take = ((max_rows - f.rows) as usize).min(batch.num_rows() - off);
            let part = batch.slice(off, take);
            let part = RecordBatch::try_new(target.clone(), part.columns().iter().zip(target.fields()).map(|(c, t)| cast(c, t.data_type())).collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
            for (i, fld) in fields.iter().enumerate() {
                f.acc[i].add(fld.ty, part.column(i));
            }
            f.w.write(&part).map_err(|e| e.to_string())?;
            f.rows += take as u64;
            off += take;
            if f.rows >= max_rows {
                files.push(finish(cur.take().unwrap(), &fields, &out_store, &out_bucket, &out_prefix).await?);
            }
        }
    }
    if let Some(f) = cur.take() {
        if f.rows > 0 {
            files.push(finish(f, &fields, &out_store, &out_bucket, &out_prefix).await?);
        }
    }
    let rows_out = files.iter().map(|f| f.records).sum();
    Ok(RewriteResponse { files, rows_in, rows_out, io: Some(counters.snapshot()), ms: t0.elapsed().as_secs_f64() * 1000.0 })
}

async fn finish(f: OpenFile, fields: &[IceField], store: &Arc<dyn ObjectStore>, bucket: &str, prefix: &str) -> Result<DataFile, String> {
    let mut w = f.w;
    let meta = w.finish().map_err(|e| e.to_string())?;
    let bytes = std::mem::take(w.inner_mut());
    let key = format!("{prefix}/{}.parquet", uuid::Uuid::new_v4());
    let len = bytes.len() as u64;
    store.put_opts(&Path::from(key.as_str()), PutPayload::from(bytes), Default::default()).await.map_err(|e| e.to_string())?;
    let rgs = meta.row_groups();
    let columns = fields
        .iter()
        .enumerate()
        .map(|(i, fld)| ColumnMetrics {
            field_id: fld.id,
            size: rgs.iter().map(|rg| rg.column(i).compressed_size() as u64).sum(),
            values: f.rows,
            nulls: f.acc[i].nulls,
            lower: schema::bound_bytes(&f.acc[i].lo),
            upper: schema::bound_bytes(&f.acc[i].hi),
        })
        .collect();
    let split_offsets = rgs.iter().filter_map(|rg| rg.file_offset()).collect::<Vec<_>>();
    Ok(DataFile {
        path: format!("s3://{bucket}/{key}"),
        bytes: len,
        records: f.rows,
        columns,
        split_offsets: if split_offsets.len() == rgs.len() { split_offsets } else { vec![] },
    })
}
