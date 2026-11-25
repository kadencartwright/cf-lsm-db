//! Object store access: one S3-compatible client per bucket (R2 / RustFS / S3),
//! wrapped per request in a counter so every RPC reports its own I/O.
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

use crate::pb::IoStats;

/// S3 settings from the environment. On Cloudflare these would be vended,
/// prefix-scoped R2 credentials (or an outbound handler in front of an R2 binding).
#[derive(Clone, Debug)]
pub struct S3Config {
    pub endpoint: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl S3Config {
    pub fn from_env() -> Self {
        let v = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
        S3Config {
            endpoint: v("S3_ENDPOINT", "http://127.0.0.1:9000"),
            region: v("S3_REGION", "us-east-1"),
            access_key_id: v("S3_ACCESS_KEY_ID", ""),
            secret_access_key: v("S3_SECRET_ACCESS_KEY", ""),
        }
    }
}

pub struct Stores {
    cfg: S3Config,
    buckets: Mutex<HashMap<String, Arc<dyn ObjectStore>>>,
}

impl Stores {
    pub fn new(cfg: S3Config) -> Self {
        Stores { cfg, buckets: Mutex::new(HashMap::new()) }
    }

    pub fn bucket(&self, name: &str) -> Result<Arc<dyn ObjectStore>, String> {
        let mut m = self.buckets.lock().unwrap();
        if let Some(s) = m.get(name) {
            return Ok(s.clone());
        }
        let s3 = AmazonS3Builder::new()
            .with_bucket_name(name)
            .with_endpoint(&self.cfg.endpoint)
            .with_region(&self.cfg.region)
            .with_access_key_id(&self.cfg.access_key_id)
            .with_secret_access_key(&self.cfg.secret_access_key)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()
            .map_err(|e| format!("s3 client for bucket {name}: {e}"))?;
        let s: Arc<dyn ObjectStore> = Arc::new(s3);
        m.insert(name.to_string(), s.clone());
        Ok(s)
    }
}

/// Split `s3://bucket/key` into (bucket, key).
pub fn split_uri(uri: &str) -> Result<(String, String), String> {
    let rest = uri.strip_prefix("s3://").ok_or_else(|| format!("expected s3://bucket/key, got {uri}"))?;
    let (b, k) = rest.split_once('/').ok_or_else(|| format!("missing key in {uri}"))?;
    if b.is_empty() || k.is_empty() {
        return Err(format!("bad uri {uri}"));
    }
    Ok((b.to_string(), k.to_string()))
}

#[derive(Default, Debug)]
pub struct Counters {
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    put_requests: AtomicU64,
    put_bytes: AtomicU64,
    list_requests: AtomicU64,
    head_requests: AtomicU64,
}

impl Counters {
    pub fn snapshot(&self) -> IoStats {
        IoStats {
            get_requests: self.get_requests.load(Relaxed),
            get_bytes: self.get_bytes.load(Relaxed),
            put_requests: self.put_requests.load(Relaxed),
            put_bytes: self.put_bytes.load(Relaxed),
            list_requests: self.list_requests.load(Relaxed),
            head_requests: self.head_requests.load(Relaxed),
        }
    }
}

/// Counts requests and bytes. `get_ranges` is NOT forwarded: the trait default
/// coalesces ranges and calls `get_opts` on this wrapper, so every GET is seen.
#[derive(Debug)]
pub struct Counting {
    inner: Arc<dyn ObjectStore>,
    pub c: Arc<Counters>,
    /// Object sizes the caller already knows (Iceberg manifests record them): HEADs for these are answered locally.
    known: HashMap<Path, u64>,
}

impl Counting {
    pub fn new(inner: Arc<dyn ObjectStore>, c: Arc<Counters>, known: HashMap<Path, u64>) -> Self {
        Counting { inner, c, known }
    }
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counting({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.c.put_requests.fetch_add(1, Relaxed);
        self.c.put_bytes.fetch_add(payload.content_length() as u64, Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.c.put_requests.fetch_add(1, Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let unconditional = options.if_match.is_none() && options.if_none_match.is_none() && options.if_modified_since.is_none() && options.if_unmodified_since.is_none() && options.version.is_none();
        if options.head && unconditional {
            if let Some(&size) = self.known.get(location) {
                let meta = ObjectMeta { location: location.clone(), last_modified: chrono::DateTime::UNIX_EPOCH, size, e_tag: None, version: None };
                return Ok(GetResult { payload: GetResultPayload::Stream(futures::stream::empty().boxed()), meta, range: 0..size, attributes: Default::default(), extensions: Default::default() });
            }
        }
        if options.head {
            self.c.head_requests.fetch_add(1, Relaxed);
        } else {
            self.c.get_requests.fetch_add(1, Relaxed);
        }
        let r = self.inner.get_opts(location, options).await?;
        let c = self.c.clone();
        let payload = match r.payload {
            GetResultPayload::Stream(s) => GetResultPayload::Stream(
                s.map(move |b: Result<Bytes>| {
                    if let Ok(b) = &b {
                        c.get_bytes.fetch_add(b.len() as u64, Relaxed);
                    }
                    b
                })
                .boxed(),
            ),
            #[allow(unreachable_patterns)]
            other => other,
        };
        Ok(GetResult { payload, ..r })
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.c.list_requests.fetch_add(1, Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.c.list_requests.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
