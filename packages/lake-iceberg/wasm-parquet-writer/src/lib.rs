//! Parquet writer compiled to wasm32-unknown-unknown with a raw C ABI (no wasm-bindgen).
//! JS writes column buffers into wasm memory, passes a little-endian "plan" describing
//! them, and gets back a pointer to [file_len u32][file bytes][stats_len u32][stats JSON].
use parquet::basic::{Compression, GzipLevel, LogicalType, Repetition, TimeUnit, Type as PhysicalType};
use parquet::data_type::{ByteArray, ByteArrayType, Int32Type, Int64Type};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;
use std::sync::Arc;

#[no_mangle]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    let mut v = Vec::<u8>::with_capacity(len.max(1));
    let p = v.as_mut_ptr();
    std::mem::forget(v);
    p
}
#[no_mangle]
pub unsafe extern "C" fn dealloc(p: *mut u8, len: usize) {
    drop(Vec::from_raw_parts(p, 0, len.max(1)));
}

struct Rd<'a> {
    b: &'a [u8],
    p: usize,
}
impl<'a> Rd<'a> {
    fn u32(&mut self) -> u32 {
        let v = u32::from_le_bytes(self.b[self.p..self.p + 4].try_into().unwrap());
        self.p += 4;
        v
    }
    fn bytes(&mut self) -> &'a [u8] {
        let n = self.u32() as usize;
        let s = &self.b[self.p..self.p + n];
        self.p += n;
        s
    }
}
unsafe fn slice<'a>(p: u32, n: u32) -> &'a [u8] {
    if n == 0 { &[] } else { std::slice::from_raw_parts(p as *const u8, n as usize) }
}

/// plan: u32 rows, u32 row_group_rows, u32 codec(0 none,1 gzip1,2 gzip6,3 snappy), u32 ncols, then per column:
///   bytes name, u32 kind(0 string,1 int32,2 int64,3 timestamptz), u32 required, i32 field_id,
///   u32 values_ptr, u32 values_len, u32 valid_ptr (0 = all valid), u32 valid_len
/// strings: values = UTF-8 of all non-null values joined by 0x00.
#[no_mangle]
pub unsafe extern "C" fn write_parquet(plan_ptr: u32, plan_len: u32) -> *mut u8 {
    let mut r = Rd { b: slice(plan_ptr, plan_len), p: 0 };
    let rows = r.u32() as usize;
    let rg = r.u32() as usize;
    let codec = match r.u32() { 1 => Compression::GZIP(GzipLevel::try_new(1).unwrap()), 2 => Compression::GZIP(GzipLevel::default()), 3 => Compression::SNAPPY, 4 => Compression::ZSTD(parquet::basic::ZstdLevel::try_new(1).unwrap()), 5 => Compression::ZSTD(parquet::basic::ZstdLevel::try_new(3).unwrap()), _ => Compression::UNCOMPRESSED };
    let ncols = r.u32() as usize;
    struct Col<'a> { kind: u32, required: bool, values: &'a [u8], valid: Option<&'a [u8]> }
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for _ in 0..ncols {
        let name = std::str::from_utf8(r.bytes()).unwrap().to_string();
        let kind = r.u32();
        let required = r.u32() == 1;
        let id = r.u32() as i32;
        let (vp, vl, mp, ml) = (r.u32(), r.u32(), r.u32(), r.u32());
        let (pt, lt) = match kind {
            0 => (PhysicalType::BYTE_ARRAY, Some(LogicalType::String)),
            1 => (PhysicalType::INT32, None),
            2 => (PhysicalType::INT64, None),
            _ => (PhysicalType::INT64, Some(LogicalType::timestamp(true, TimeUnit::MICROS))),
        };
        fields.push(Arc::new(
            Type::primitive_type_builder(&name, pt)
                .with_repetition(if required { Repetition::REQUIRED } else { Repetition::OPTIONAL })
                .with_logical_type(lt)
                .with_id(Some(id))
                .build()
                .unwrap(),
        ));
        cols.push(Col { kind, required, values: slice(vp, vl), valid: if mp == 0 { None } else { Some(slice(mp, ml)) } });
    }
    let schema = Arc::new(Type::group_type_builder("schema").with_fields(fields).build().unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(codec)
            .set_max_row_group_row_count(Some(rg))
            .set_dictionary_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_created_by("cloudflare-slate parquet wasm".into())
            .build(),
    );
    // Pre-split strings and decode numbers once.
    enum Vals { S(Vec<ByteArray>), I(Vec<i32>), L(Vec<i64>) }
    let decoded: Vec<Vals> = cols
        .iter()
        .map(|c| match c.kind {
            // k non-null strings are joined with k-1 NULs, so an empty buffer means k = 0 OR one "".
            0 => {
                let k = match c.valid { Some(v) => v.iter().filter(|b| **b != 0).count(), None => rows };
                Vals::S(if k == 0 { vec![] } else { c.values.split(|b| *b == 0).map(|s| ByteArray::from(bytes::Bytes::copy_from_slice(s))).collect() })
            }
            1 => Vals::I(c.values.chunks_exact(4).map(|x| i32::from_le_bytes(x.try_into().unwrap())).collect()),
            _ => Vals::L(c.values.chunks_exact(8).map(|x| i64::from_le_bytes(x.try_into().unwrap())).collect()),
        })
        .collect();
    // value index of each row's first value in each column (for optional columns)
    let mut out = Vec::<u8>::new();
    {
        let mut w = SerializedFileWriter::new(&mut out, schema, props).unwrap();
        let mut vstart = vec![0usize; ncols];
        let mut start = 0;
        while start < rows {
            let end = (start + rg).min(rows);
            let mut g = w.next_row_group().unwrap();
            for (ci, c) in cols.iter().enumerate() {
                let defs: Option<Vec<i16>> = c.valid.map(|v| v[start..end].iter().map(|b| *b as i16).collect());
                let nvals = match &defs { Some(d) => d.iter().filter(|x| **x == 1).count(), None => end - start };
                let vs = vstart[ci];
                vstart[ci] += nvals;
                let mut cw = g.next_column().unwrap().unwrap();
                match &decoded[ci] {
                    Vals::S(v) => { cw.typed::<ByteArrayType>().write_batch(&v[vs..vs + nvals], defs.as_deref(), None).unwrap(); }
                    Vals::I(v) => { cw.typed::<Int32Type>().write_batch(&v[vs..vs + nvals], defs.as_deref(), None).unwrap(); }
                    Vals::L(v) => { cw.typed::<Int64Type>().write_batch(&v[vs..vs + nvals], defs.as_deref(), None).unwrap(); }
                }
                let _ = c.required;
                cw.close().unwrap();
            }
            g.close().unwrap();
            start = end;
        }
        w.close().unwrap();
    }
    let n = out.len();
    let res = alloc(4 + n);
    std::ptr::copy_nonoverlapping((n as u32).to_le_bytes().as_ptr(), res, 4);
    std::ptr::copy_nonoverlapping(out.as_ptr(), res.add(4), n);
    res
}
