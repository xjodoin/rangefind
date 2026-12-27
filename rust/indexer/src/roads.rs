//! Decode a PBF twice per region, once for candidate ways/relations and
//! once for referenced nodes. Profiles replay bounded compressed frames.
//! Access rules, penalties, restrictions and geometry stay in the existing
//! extractor. The spool is temporary, never an input to the public runtime.
//!
//! Wire format `RFROAD02` (breaking change from `RFROAD01`):
//! - Header: 8-byte magic `b"RFROAD02"` + 8-byte LE `u64` split offset.
//! - Each section is a sequence of frames terminated by a `0u32` LE word.
//! - Frame header: `compressed_len: u32 LE`, `raw_len: u32 LE`,
//!   `crc32: u32 LE` computed over the **compressed** bytes (fast reject
//!   before LZ4 decompression).
//! - All OSM IDs (way ID, way ref node ID, relation ID, relation member ID,
//!   node ID) are encoded as exact 8-byte LE `u64` integers (no `f64`
//!   truncation risk). Negative OSM IDs are rejected cleanly.
use crate::err;
use napi::{bindgen_prelude::Buffer, Result};
use napi_derive::napi;
use osmpbf::{Blob, BlobDecode, BlobReader, BlobType, ByteOffset, RelMemberType};
use rayon::prelude::*;
use roaring::{RoaringBitmap, RoaringTreemap};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};

const MAGIC: &[u8; 8] = b"RFROAD02";
const MAX: usize = 128 * 1024 * 1024;
const FRAME_TARGET: usize = 1024 * 1024;
const IO_BUF: usize = 256 * 1024;
const BLOB_BATCH: usize = 64;

#[inline]
fn word(b: &mut Vec<u8>, v: usize) -> Result<()> {
    b.extend_from_slice(&u32::try_from(v).map_err(err)?.to_le_bytes());
    Ok(())
}

#[inline]
fn string(b: &mut Vec<u8>, s: &str) -> Result<()> {
    word(b, s.len())?;
    b.extend_from_slice(s.as_bytes());
    Ok(())
}

#[inline]
fn validate_id(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| err(format!("Invalid OSM id: {v}")))
}

#[inline]
fn write_id(b: &mut Vec<u8>, v: u64) {
    b.extend_from_slice(&v.to_le_bytes());
}

fn write_tags<'a>(b: &mut Vec<u8>, items: impl Iterator<Item = (&'a str, &'a str)>) -> Result<()> {
    let start = b.len();
    b.extend_from_slice(&0u32.to_le_bytes());
    let mut n = 0u32;
    for (key, value) in items {
        string(b, key)?;
        string(b, value)?;
        n = n.checked_add(1).ok_or_else(|| err("Too many tags"))?;
    }
    b[start..start + 4].copy_from_slice(&n.to_le_bytes());
    Ok(())
}

/// Write tags in a single pass while evaluating `match_fn`, returning `true`
/// if any tag matched. Caller truncates `b` back on `false`.
fn write_tags_matching<'a>(
    b: &mut Vec<u8>,
    items: impl Iterator<Item = (&'a str, &'a str)>,
    mut match_fn: impl FnMut(&str, &str),
) -> Result<()> {
    let start = b.len();
    b.extend_from_slice(&0u32.to_le_bytes());
    let mut n = 0u32;
    for (key, value) in items {
        match_fn(key, value);
        string(b, key)?;
        string(b, value)?;
        n = n.checked_add(1).ok_or_else(|| err("Too many tags"))?;
    }
    b[start..start + 4].copy_from_slice(&n.to_le_bytes());
    Ok(())
}

fn frame(out: &mut impl Write, b: &mut Vec<u8>, scratch: &mut Vec<u8>) -> Result<()> {
    if b.is_empty() {
        return Ok(());
    }
    if b.len() > MAX {
        return Err(err("Oversized road block"));
    }
    let max_compressed = lz4_flex::block::get_maximum_output_size(b.len());
    if scratch.len() < max_compressed {
        scratch.resize(max_compressed, 0);
    }
    let compressed_len = lz4_flex::block::compress_into(b, scratch).map_err(err)?;
    let compressed = &scratch[..compressed_len];
    let crc = crc32fast::hash(compressed);
    let clen = u32::try_from(compressed_len).map_err(err)?;
    let raw_len = u32::try_from(b.len()).map_err(err)?;
    for n in [clen, raw_len, crc] {
        out.write_all(&n.to_le_bytes()).map_err(err)?;
    }
    out.write_all(compressed).map_err(err)?;
    b.clear();
    Ok(())
}

#[inline]
fn is_way(key: &str, value: &str) -> bool {
    key == "highway" || (key == "route" && matches!(value, "ferry" | "shuttle_train" | "shuttle"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RelMatch {
    None,
    Route,
    ViaJunction,
}

#[inline]
fn classify_relation(key: &str, value: &str) -> RelMatch {
    if key != "type" {
        return RelMatch::None;
    }
    match value {
        "route" => RelMatch::Route,
        "restriction" | "destination_sign" | "connectivity" => RelMatch::ViaJunction,
        _ => RelMatch::None,
    }
}

/// Fast `RoaringTreemap` lookup caching the last `(hi_u32, Option<&RoaringBitmap>)`
/// partition to avoid repeated tree lookups during sorted dense-node scans.
struct RefSet<'a> {
    partitions: &'a [(u32, &'a RoaringBitmap)],
    cached_hi: u32,
    cached_bm: Option<&'a RoaringBitmap>,
}

impl<'a> RefSet<'a> {
    #[inline]
    fn new(partitions: &'a [(u32, &'a RoaringBitmap)]) -> Self {
        let (cached_hi, cached_bm) = match partitions.first() {
            Some(&(hi, bm)) => (hi, Some(bm)),
            None => (0, None),
        };
        Self {
            partitions,
            cached_hi,
            cached_bm,
        }
    }

    #[inline]
    fn contains(&mut self, value: u64) -> bool {
        let hi = (value >> 32) as u32;
        if hi != self.cached_hi {
            self.cached_hi = hi;
            self.cached_bm = self
                .partitions
                .binary_search_by_key(&hi, |&(k, _)| k)
                .ok()
                .map(|idx| self.partitions[idx].1);
        }
        match self.cached_bm {
            Some(bm) => bm.contains(value as u32),
            None => false,
        }
    }
}

struct Pass1Blob {
    offset: ByteOffset,
    contains_nodes: bool,
    encoded: Vec<u8>,
    node_refs: Vec<u64>,
}

fn decode_pass1_blob(blob: Blob, offset: ByteOffset) -> Result<Option<Pass1Blob>> {
    let BlobDecode::OsmData(block) = blob.decode().map_err(err)? else {
        return Ok(None);
    };
    let mut contains_nodes = false;
    let mut encoded = Vec::new();
    let mut node_refs = Vec::new();
    for group in block.groups() {
        if !contains_nodes
            && (group.dense_nodes().next().is_some() || group.nodes().next().is_some())
        {
            contains_nodes = true;
        }
        for way in group.ways() {
            let record_start = encoded.len();
            encoded.push(1);
            encoded.extend_from_slice(&[0u8; 8]);
            let mut matched = false;
            write_tags_matching(&mut encoded, way.tags(), |k, v| {
                if !matched && is_way(k, v) {
                    matched = true;
                }
            })?;
            if !matched {
                encoded.truncate(record_start);
                continue;
            }
            let wid = validate_id(way.id())?;
            encoded[record_start + 1..record_start + 9].copy_from_slice(&wid.to_le_bytes());

            let ref_count_pos = encoded.len();
            encoded.extend_from_slice(&0u32.to_le_bytes());
            let mut ref_count = 0u32;
            for r in way.refs() {
                let rid = validate_id(r)?;
                node_refs.push(rid);
                write_id(&mut encoded, rid);
                ref_count = ref_count
                    .checked_add(1)
                    .ok_or_else(|| err("Too many way refs"))?;
            }
            encoded[ref_count_pos..ref_count_pos + 4].copy_from_slice(&ref_count.to_le_bytes());
        }
        for r in group.relations() {
            let record_start = encoded.len();
            encoded.push(2);
            encoded.extend_from_slice(&[0u8; 8]);
            let mut rel_match = RelMatch::None;
            write_tags_matching(&mut encoded, r.tags(), |k, v| {
                let kind = classify_relation(k, v);
                if kind == RelMatch::ViaJunction {
                    rel_match = RelMatch::ViaJunction;
                } else if kind == RelMatch::Route && rel_match == RelMatch::None {
                    rel_match = RelMatch::Route;
                }
            })?;
            if rel_match == RelMatch::None {
                encoded.truncate(record_start);
                continue;
            }
            let rid = validate_id(r.id())?;
            encoded[record_start + 1..record_start + 9].copy_from_slice(&rid.to_le_bytes());

            let needs_via = rel_match == RelMatch::ViaJunction;
            let member_count_pos = encoded.len();
            encoded.extend_from_slice(&0u32.to_le_bytes());
            let mut member_count = 0u32;
            for m in r.members() {
                let role = m.role().map_err(err)?;
                let member_id = validate_id(m.member_id)?;
                let type_byte = match m.member_type {
                    RelMemberType::Node => {
                        if needs_via && role == "via" {
                            node_refs.push(member_id);
                        }
                        0
                    }
                    RelMemberType::Way => 1,
                    RelMemberType::Relation => 2,
                };
                encoded.push(type_byte);
                write_id(&mut encoded, member_id);
                string(&mut encoded, role)?;
                member_count = member_count
                    .checked_add(1)
                    .ok_or_else(|| err("Too many relation members"))?;
            }
            encoded[member_count_pos..member_count_pos + 4]
                .copy_from_slice(&member_count.to_le_bytes());
        }
    }
    Ok(Some(Pass1Blob {
        offset,
        contains_nodes,
        encoded,
        node_refs,
    }))
}

fn decode_pass2_blob(blob: Blob, partitions: &[(u32, &RoaringBitmap)]) -> Result<Vec<u8>> {
    let BlobDecode::OsmData(block) = blob.decode().map_err(err)? else {
        return Ok(Vec::new());
    };
    let mut ref_set = RefSet::new(partitions);
    let mut encoded = Vec::new();
    for group in block.groups() {
        // Ordering matters for deterministic extraction on mixed blocks.
        macro_rules! collect_nodes {
            ($it:expr) => {
                for n in $it {
                    let Ok(nid) = u64::try_from(n.id()) else {
                        continue;
                    };
                    if ref_set.contains(nid) {
                        write_id(&mut encoded, nid);
                        encoded.extend_from_slice(&n.nano_lat().to_le_bytes());
                        encoded.extend_from_slice(&n.nano_lon().to_le_bytes());
                        write_tags(&mut encoded, n.tags())?;
                    }
                }
            };
        }
        collect_nodes!(group.dense_nodes());
        collect_nodes!(group.nodes());
    }
    Ok(encoded)
}

#[napi(catch_unwind)]
pub fn prepare_roads(input: String, output: String) -> Result<()> {
    let mut out = BufWriter::with_capacity(IO_BUF, File::create_new(output).map_err(err)?);
    out.write_all(MAGIC).map_err(err)?;
    out.write_all(&[0; 8]).map_err(err)?;

    let mut refs = RoaringTreemap::new();
    let mut node_offsets: Vec<ByteOffset> = Vec::new();
    let mut buf = Vec::with_capacity(FRAME_TARGET * 2);
    let mut lz4_scratch = Vec::new();
    let mut blocks = 0u64;

    // Pass 1: decode way/relation blobs in parallel ordered batches and record
    // per-blob node presence + file offsets so Pass 2 seeks past non-node blobs.
    {
        let file = File::open(&input).map_err(err)?;
        let reader =
            BlobReader::new_seekable(BufReader::with_capacity(IO_BUF, file)).map_err(err)?;
        let mut batch: Vec<(Blob, ByteOffset)> = Vec::with_capacity(BLOB_BATCH);

        let flush_pass1 = |batch: &mut Vec<(Blob, ByteOffset)>,
                           refs: &mut RoaringTreemap,
                           node_offsets: &mut Vec<ByteOffset>,
                           buf: &mut Vec<u8>,
                           lz4_scratch: &mut Vec<u8>,
                           out: &mut BufWriter<File>,
                           blocks: &mut u64|
         -> Result<()> {
            if batch.is_empty() {
                return Ok(());
            }
            let work = std::mem::take(batch);
            let decoded: Vec<Result<Option<Pass1Blob>>> = work
                .into_par_iter()
                .map(|(blob, off)| decode_pass1_blob(blob, off))
                .collect();
            for item in decoded {
                let Some(parsed) = item? else {
                    continue;
                };
                *blocks += 1;
                if parsed.contains_nodes {
                    node_offsets.push(parsed.offset);
                }
                for rid in parsed.node_refs {
                    refs.insert(rid);
                }
                if !parsed.encoded.is_empty() {
                    buf.extend_from_slice(&parsed.encoded);
                    if buf.len() >= FRAME_TARGET {
                        frame(out, buf, lz4_scratch)?;
                    }
                }
            }
            Ok(())
        };

        for blob in reader {
            let blob = blob.map_err(err)?;
            if blob.get_type() != BlobType::OsmData {
                continue;
            }
            let offset = blob
                .offset()
                .ok_or_else(|| err("Missing PBF blob offset"))?;
            batch.push((blob, offset));
            if batch.len() >= BLOB_BATCH {
                flush_pass1(
                    &mut batch,
                    &mut refs,
                    &mut node_offsets,
                    &mut buf,
                    &mut lz4_scratch,
                    &mut out,
                    &mut blocks,
                )?;
            }
        }
        flush_pass1(
            &mut batch,
            &mut refs,
            &mut node_offsets,
            &mut buf,
            &mut lz4_scratch,
            &mut out,
            &mut blocks,
        )?;
    }

    frame(&mut out, &mut buf, &mut lz4_scratch)?;
    out.write_all(&0u32.to_le_bytes()).map_err(err)?;

    if blocks == 0 {
        return Err(err("No OSM data blocks"));
    }

    let split = out.stream_position().map_err(err)?;

    // Optimize roaring containers before Pass 2 and snapshot sorted partition
    // references for lock-free cached lookups across rayon workers.
    refs.optimize();
    let partitions: Vec<(u32, &RoaringBitmap)> = refs.bitmaps().collect();

    // Pass 2: seek directly to blobs flagged as containing nodes and decode in
    // parallel ordered batches.
    if !partitions.is_empty() && !node_offsets.is_empty() {
        let file = File::open(&input).map_err(err)?;
        let mut reader =
            BlobReader::new_seekable(BufReader::with_capacity(IO_BUF, file)).map_err(err)?;
        let mut batch: Vec<Blob> = Vec::with_capacity(BLOB_BATCH);

        let flush_pass2 = |batch: &mut Vec<Blob>,
                           partitions: &[(u32, &RoaringBitmap)],
                           buf: &mut Vec<u8>,
                           lz4_scratch: &mut Vec<u8>,
                           out: &mut BufWriter<File>|
         -> Result<()> {
            if batch.is_empty() {
                return Ok(());
            }
            let work = std::mem::take(batch);
            let decoded: Vec<Result<Vec<u8>>> = work
                .into_par_iter()
                .map(|blob| decode_pass2_blob(blob, partitions))
                .collect();
            for item in decoded {
                let encoded = item?;
                if !encoded.is_empty() {
                    buf.extend_from_slice(&encoded);
                    if buf.len() >= FRAME_TARGET {
                        frame(out, buf, lz4_scratch)?;
                    }
                }
            }
            Ok(())
        };

        for offset in node_offsets {
            let blob = reader.blob_from_offset(offset).map_err(err)?;
            batch.push(blob);
            if batch.len() >= BLOB_BATCH {
                flush_pass2(&mut batch, &partitions, &mut buf, &mut lz4_scratch, &mut out)?;
            }
        }
        flush_pass2(&mut batch, &partitions, &mut buf, &mut lz4_scratch, &mut out)?;
    }

    frame(&mut out, &mut buf, &mut lz4_scratch)?;
    out.write_all(&0u32.to_le_bytes()).map_err(err)?;

    out.seek(SeekFrom::Start(8)).map_err(err)?;
    out.write_all(&split.to_le_bytes()).map_err(err)?;
    out.flush().map_err(err)
}

fn read_u32(reader: &mut impl Read) -> Result<u32> {
    let mut b = [0; 4];
    reader.read_exact(&mut b).map_err(err)?;
    Ok(u32::from_le_bytes(b))
}

#[napi]
pub struct RoadReader {
    reader: BufReader<File>,
    end: u64,
    scratch: Vec<u8>,
}

impl RoadReader {
    pub fn next_frame_vec(&mut self) -> Result<Option<Vec<u8>>> {
        let n = read_u32(&mut self.reader)? as usize;
        if n == 0 {
            if self.reader.stream_position().map_err(err)? != self.end {
                return Err(err("Short road section"));
            }
            return Ok(None);
        }
        let raw = read_u32(&mut self.reader)? as usize;
        let crc = read_u32(&mut self.reader)?;
        if raw > MAX || n > lz4_flex::block::get_maximum_output_size(MAX) {
            return Err(err("Invalid road frame size"));
        }
        self.scratch.resize(n, 0);
        self.reader.read_exact(&mut self.scratch).map_err(err)?;
        // Verify CRC32 over compressed bytes before paying for LZ4 decompression.
        if crc32fast::hash(&self.scratch) != crc {
            return Err(err("Road frame checksum mismatch"));
        }
        let b = lz4_flex::decompress(&self.scratch, raw).map_err(err)?;
        if b.len() != raw {
            return Err(err("Road frame length mismatch"));
        }
        Ok(Some(b))
    }
}

#[napi]
impl RoadReader {
    #[napi(constructor)]
    pub fn new(path: String, nodes: bool) -> Result<Self> {
        let mut f = File::open(path).map_err(err)?;
        let len = f.metadata().map_err(err)?.len();
        let mut b = [0; 8];
        f.read_exact(&mut b).map_err(err)?;
        if &b != MAGIC {
            return Err(err("Invalid road cache"));
        }
        f.read_exact(&mut b).map_err(err)?;
        let split = u64::from_le_bytes(b);
        if split < 20 || split > len.saturating_sub(4) {
            return Err(err("Invalid road cache offset"));
        }
        if nodes {
            f.seek(SeekFrom::Start(split)).map_err(err)?;
        }
        Ok(Self {
            reader: BufReader::with_capacity(IO_BUF, f),
            end: if nodes { len } else { split },
            scratch: Vec::new(),
        })
    }

    #[napi]
    pub fn next_frame(&mut self) -> Result<Option<Buffer>> {
        Ok(self.next_frame_vec()?.map(Into::into))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_path(name: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("rangefind_roads_{}_{}_{}", std::process::id(), n, name))
    }

    #[test]
    fn validate_id_rejects_negative_and_preserves_full_range() {
        assert!(validate_id(-1).is_err());
        assert!(validate_id(i64::MIN).is_err());
        assert_eq!(validate_id(0).unwrap(), 0);
        // Above JS MAX_SAFE_INTEGER (2^53 - 1) must remain exact without f64 rounding.
        let large = (1i64 << 54) + 1;
        assert_eq!(validate_id(large).unwrap(), large as u64);
        assert_eq!(validate_id(i64::MAX).unwrap(), i64::MAX as u64);
    }

    #[test]
    fn classify_relation_marks_via_junction_types() {
        assert_eq!(classify_relation("type", "route"), RelMatch::Route);
        assert_eq!(
            classify_relation("type", "restriction"),
            RelMatch::ViaJunction
        );
        assert_eq!(
            classify_relation("type", "destination_sign"),
            RelMatch::ViaJunction
        );
        assert_eq!(
            classify_relation("type", "connectivity"),
            RelMatch::ViaJunction
        );
        assert_eq!(classify_relation("type", "multipolygon"), RelMatch::None);
        assert_eq!(classify_relation("route", "restriction"), RelMatch::None);
    }

    #[test]
    fn ref_set_caches_partition_and_matches_treemap() {
        let mut tm = RoaringTreemap::new();
        let ids = [1u64, 42, 1000, (1u64 << 32) + 7, (5u64 << 32) + 99];
        for &x in &ids {
            tm.insert(x);
        }
        tm.optimize();
        let parts: Vec<(u32, &RoaringBitmap)> = tm.bitmaps().collect();
        let mut rs = RefSet::new(&parts);
        for &x in &ids {
            assert!(rs.contains(x));
        }
        assert!(!rs.contains(2));
        assert!(!rs.contains((2u64 << 32) + 7));
        assert!(!rs.contains((5u64 << 32) + 100));
    }

    #[test]
    fn crc_rejects_corrupt_compressed_frame_before_decompress() {
        let path = temp_path("corrupt.rfroad");
        let path_str = path.to_string_lossy().into_owned();
        {
            let mut out = BufWriter::new(File::create(&path).unwrap());
            out.write_all(MAGIC).unwrap();
            out.write_all(&0u64.to_le_bytes()).unwrap();
            let mut payload = b"hello road frame payload".to_vec();
            let mut scratch = Vec::new();
            frame(&mut out, &mut payload, &mut scratch).unwrap();
            out.write_all(&0u32.to_le_bytes()).unwrap();
            let split = out.stream_position().unwrap();
            out.write_all(&0u32.to_le_bytes()).unwrap();
            out.seek(SeekFrom::Start(8)).unwrap();
            out.write_all(&split.to_le_bytes()).unwrap();
            out.flush().unwrap();
        }
        // Corrupt a byte inside the compressed payload (header 16 + frame header 12 = offset 28).
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[28] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let mut reader = RoadReader::new(path_str, false).unwrap();
        let err = reader.next_frame_vec().unwrap_err();
        assert!(err.reason.contains("checksum mismatch"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn write_tags_matching_single_pass_and_truncate() {
        let mut buf = vec![0xaa];
        let mut matched = false;
        write_tags_matching(
            &mut buf,
            [("name", "Main St"), ("highway", "primary")].into_iter(),
            |k, v| {
                if is_way(k, v) {
                    matched = true;
                }
            },
        )
        .unwrap();
        assert!(matched);
        assert_eq!(u32::from_le_bytes(buf[1..5].try_into().unwrap()), 2);

        let mut buf2 = Vec::new();
        let start = buf2.len();
        let mut matched2 = false;
        write_tags_matching(
            &mut buf2,
            [("building", "yes")].into_iter(),
            |k, v| {
                if is_way(k, v) {
                    matched2 = true;
                }
            },
        )
        .unwrap();
        assert!(!matched2);
        buf2.truncate(start);
        assert!(buf2.is_empty());
    }

    #[test]
    #[ignore = "benchmarks real Luxembourg PBF extract"]
    fn bench_luxembourg_roads() {
        let pbf = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/osm-geo/data/luxembourg-latest.osm.pbf");
        assert!(pbf.exists(), "missing Luxembourg PBF at {}", pbf.display());
        let pbf_str = pbf.to_string_lossy().into_owned();
        let out1 = temp_path("lux1.rfroad");
        let out2 = temp_path("lux2.rfroad");
        let out1_str = out1.to_string_lossy().into_owned();
        let out2_str = out2.to_string_lossy().into_owned();
        let _ = std::fs::remove_file(&out1);
        let _ = std::fs::remove_file(&out2);

        let t0 = std::time::Instant::now();
        prepare_roads(pbf_str.clone(), out1_str.clone()).unwrap();
        let dt1 = t0.elapsed();
        let size = std::fs::metadata(&out1).unwrap().len();

        let t1 = std::time::Instant::now();
        prepare_roads(pbf_str, out2_str.clone()).unwrap();
        let dt2 = t1.elapsed();

        // Determinism: two parallel runs must produce byte-identical output.
        let b1 = std::fs::read(&out1).unwrap();
        let b2 = std::fs::read(&out2).unwrap();
        assert_eq!(b1.len(), b2.len());
        assert_eq!(crc32fast::hash(&b1), crc32fast::hash(&b2));
        assert_eq!(b1, b2, "parallel prepare_roads output must be deterministic");

        // Verify both sections read back cleanly.
        let mut r_ways = RoadReader::new(out1_str.clone(), false).unwrap();
        let mut way_frames = 0usize;
        let mut way_bytes = 0usize;
        while let Some(f) = r_ways.next_frame_vec().unwrap() {
            way_frames += 1;
            way_bytes += f.len();
        }
        let mut r_nodes = RoadReader::new(out1_str, true).unwrap();
        let mut node_frames = 0usize;
        let mut node_bytes = 0usize;
        while let Some(f) = r_nodes.next_frame_vec().unwrap() {
            node_frames += 1;
            node_bytes += f.len();
        }
        println!(
            "luxembourg RFROAD02: run1={dt1:?} run2={dt2:?} file={size}B ways=({way_frames} frames, {way_bytes}B) nodes=({node_frames} frames, {node_bytes}B)"
        );
        let _ = std::fs::remove_file(out1);
        let _ = std::fs::remove_file(out2);
    }
}
