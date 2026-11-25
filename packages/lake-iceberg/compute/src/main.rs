//! slate-lake-compute: gRPC (HTTP/2) and gRPC-web (HTTP/1.1) server for the
//! data-heavy Iceberg work that cannot run inside a Worker. Designed to run as a
//! Cloudflare Container behind a Durable Object (locally: Docker).
//!
//! Env: PORT (default 50051), S3_ENDPOINT, S3_REGION, S3_ACCESS_KEY_ID,
//! S3_SECRET_ACCESS_KEY, MEMORY_LIMIT_MB (DataFusion memory pool), COMPUTE_TOKEN
//! (optional bearer token required in the `authorization` metadata).
mod json;
mod query;
mod rewrite;
mod schema;
mod store;

pub mod pb {
    tonic::include_proto!("slate.lake.compute.v1");
}

use std::sync::Arc;

use pb::lake_compute_server::{LakeCompute, LakeComputeServer};
use pb::{HealthRequest, HealthResponse, QueryChunk, QueryRequest, RewriteRequest, RewriteResponse};
use tokio::sync::mpsc;
use tokio_stream_shim::ReceiverStream;
use tonic::{Request, Response, Status};

struct Svc {
    stores: Arc<store::Stores>,
    token: Option<String>,
}

impl Svc {
    fn auth<T>(&self, r: &Request<T>) -> Result<(), Status> {
        let Some(t) = &self.token else { return Ok(()) };
        let got = r.metadata().get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
        if got == format!("Bearer {t}") { Ok(()) } else { Err(Status::unauthenticated("bad or missing token")) }
    }
}

#[tonic::async_trait]
impl LakeCompute for Svc {
    async fn rewrite(&self, r: Request<RewriteRequest>) -> Result<Response<RewriteResponse>, Status> {
        self.auth(&r)?;
        rewrite::rewrite(&self.stores, r.into_inner()).await.map(Response::new).map_err(Status::internal)
    }

    type QueryStream = ReceiverStream<Result<QueryChunk, Status>>;
    async fn query(&self, r: Request<QueryRequest>) -> Result<Response<Self::QueryStream>, Status> {
        self.auth(&r)?;
        let (tx, rx) = mpsc::channel(16);
        let stores = self.stores.clone();
        let req = r.into_inner();
        tokio::spawn(async move {
            if let Err(e) = query::run(stores, req, tx.clone()).await {
                let _ = tx.send(Err(Status::invalid_argument(e))).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn health(&self, _r: Request<HealthRequest>) -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(HealthResponse { version: env!("CARGO_PKG_VERSION").into(), engine: "datafusion 56 / arrow 60 / object_store 0.14".into() }))
    }
}

/// Minimal mpsc → Stream adapter (avoids another dependency).
mod tokio_stream_shim {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::sync::mpsc::Receiver;
    pub struct ReceiverStream<T>(Receiver<T>);
    impl<T> ReceiverStream<T> {
        pub fn new(r: Receiver<T>) -> Self {
            ReceiverStream(r)
        }
    }
    impl<T> futures::Stream for ReceiverStream<T> {
        type Item = T;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            self.0.poll_recv(cx)
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(50051);
    let addr = format!("0.0.0.0:{port}").parse()?;
    let svc = Svc { stores: Arc::new(store::Stores::new(store::S3Config::from_env())), token: std::env::var("COMPUTE_TOKEN").ok().filter(|t| !t.is_empty()) };
    let grpc = LakeComputeServer::new(svc).max_decoding_message_size(512 << 20).max_encoding_message_size(512 << 20);
    eprintln!("slate-lake-compute listening on {addr} (gRPC over h2c, gRPC-web over HTTP/1.1)");
    tonic::transport::Server::builder()
        .accept_http1(true)
        .layer(tonic_web::GrpcWebLayer::new())
        .add_service(grpc)
        .serve(addr)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    //! Native gRPC (HTTP/2, tonic client) against an in-process server: the path
    //! a Worker's inbound-TCP forward or any gRPC client uses. NDJSON sources only,
    //! so no object store is needed.
    use super::*;
    use pb::lake_compute_client::LakeComputeClient;
    use pb::Source;

    const SCHEMA: &str = r#"{"type":"struct","fields":[{"id":1,"name":"team_id","required":true,"type":"int"},{"id":2,"name":"ts","required":true,"type":"timestamptz"},{"id":3,"name":"name","required":false,"type":"string"}]}"#;

    async fn serve(token: Option<&str>) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let svc = Svc { stores: Arc::new(store::Stores::new(store::S3Config::from_env())), token: token.map(String::from) };
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .accept_http1(true)
                .layer(tonic_web::GrpcWebLayer::new())
                .add_service(LakeComputeServer::new(svc))
                .serve_with_incoming(tokio_stream_listener(l))
                .await
                .unwrap();
        });
        format!("http://{addr}")
    }

    fn tokio_stream_listener(l: tokio::net::TcpListener) -> impl futures::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
        futures::stream::unfold(l, |l| async move { Some((l.accept().await.map(|(s, _)| s), l)) })
    }

    #[tokio::test]
    async fn query_over_native_grpc_streams_rows_and_stats() {
        let url = serve(None).await;
        let mut c = LakeComputeClient::connect(url).await.unwrap();
        let rows = (0..1000).map(|i| format!(r#"{{"team_id":{},"ts":{},"name":{}}}"#, i % 7, 1_767_225_600_000_000i64 + i * 3_600_000_000, if i % 5 == 0 { "null".into() } else { format!("\"n{}\"", i % 3) })).collect::<Vec<_>>().join("\n");
        let req = QueryRequest {
            sql: "SELECT team_id, count(*) c, count(name) named, min(ts) first FROM t GROUP BY 1 ORDER BY 1".into(),
            sources: vec![Source { name: "t".into(), iceberg_schema_json: SCHEMA.into(), parquet_paths: vec![], ndjson: rows.into_bytes(), parquet_sizes: vec![] }],
            setup: vec![],
        };
        let mut s = c.query(req).await.unwrap().into_inner();
        let mut out = Vec::new();
        let mut stats = None;
        let mut columns = vec![];
        while let Some(chunk) = s.message().await.unwrap() {
            if !chunk.columns.is_empty() {
                columns = chunk.columns.clone();
            }
            out.extend(String::from_utf8(chunk.ndjson).unwrap().lines().map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()));
            if chunk.stats.is_some() {
                stats = chunk.stats;
            }
        }
        assert_eq!(columns, vec!["team_id", "c", "named", "first"]);
        assert_eq!(out.len(), 7);
        assert_eq!(out[0]["team_id"], 0);
        assert_eq!(out.iter().map(|r| r["c"].as_u64().unwrap()).sum::<u64>(), 1000);
        assert_eq!(out.iter().map(|r| r["named"].as_u64().unwrap()).sum::<u64>(), 800);
        assert_eq!(out[0]["first"], "2026-01-01T00:00:00Z");
        assert_eq!(stats.unwrap().rows, 7);
    }

    #[tokio::test]
    async fn bad_sql_is_invalid_argument_and_token_is_enforced() {
        let url = serve(Some("t0k")).await;
        let mut c = LakeComputeClient::connect(url).await.unwrap();
        let e = c.health(HealthRequest {}).await;
        assert!(e.is_ok(), "health is unauthenticated");
        let e = c.query(QueryRequest { sql: "SELECT 1".into(), sources: vec![], setup: vec![] }).await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::Unauthenticated);
        let mut r = tonic::Request::new(QueryRequest { sql: "SELEC nope".into(), sources: vec![], setup: vec![] });
        r.metadata_mut().insert("authorization", "Bearer t0k".parse().unwrap());
        let mut s = c.query(r).await.unwrap().into_inner();
        let e = s.message().await.unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn json_property_functions() {
        let url = serve(None).await;
        let mut c = LakeComputeClient::connect(url).await.unwrap();
        const P: &str = r#"{"type":"struct","fields":[{"id":1,"name":"properties","required":false,"type":"string"}]}"#;
        let rows = [
            r#"{"properties":"{\"revenue\":12.5,\"sku\":\"A-1\",\"qty\":\"3\",\"tags\":[1,2]}"}"#,
            r#"{"properties":"{\"revenue\":null}"}"#,
            r#"{"properties":"not json"}"#,
            r#"{"properties":null}"#,
        ]
        .join("\n");
        let req = QueryRequest {
            sql: "SELECT json_num(properties, 'revenue') r, json_str(properties, 'sku') s, json_num(properties, 'qty') q, json_str(properties, 'tags') t, json_str(properties, 'missing') m FROM t".into(),
            sources: vec![Source { name: "t".into(), iceberg_schema_json: P.into(), parquet_paths: vec![], ndjson: rows.into_bytes(), parquet_sizes: vec![] }],
            setup: vec![],
        };
        let mut s = c.query(req).await.unwrap().into_inner();
        let mut out = Vec::new();
        while let Some(chunk) = s.message().await.unwrap() {
            out.extend(String::from_utf8(chunk.ndjson).unwrap().lines().map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()));
        }
        assert_eq!(out.len(), 4);
        assert_eq!(out[0]["r"], 12.5);
        assert_eq!(out[0]["s"], "A-1");
        assert_eq!(out[0]["q"], 3.0);
        assert_eq!(out[0]["t"], "[1,2]");
        assert!(out[0].get("m").is_none() || out[0]["m"].is_null());
        for r in &out[1..] {
            assert!(r.get("r").is_none() || r["r"].is_null());
        }
    }

    #[test]
    fn iceberg_bounds_serialization() {
        use schema::{bound_bytes, Bound};
        assert_eq!(bound_bytes(&Some(Bound::I32(-2))), Some((-2i32).to_le_bytes().to_vec()));
        assert_eq!(bound_bytes(&Some(Bound::I64(1 << 40))), Some((1i64 << 40).to_le_bytes().to_vec()));
        assert_eq!(bound_bytes(&Some(Bound::Str("abc".into()))), Some(b"abc".to_vec()));
        assert_eq!(bound_bytes(&Some(Bound::Str("x".repeat(17)))), None, "no truncated string bounds");
        let f = schema::parse(SCHEMA).unwrap();
        let s = schema::arrow_schema(&f);
        assert_eq!(s.field(0).metadata().get("PARQUET:field_id").map(String::as_str), Some("1"));
        assert!(!s.field(0).is_nullable() && s.field(2).is_nullable());
    }
}
