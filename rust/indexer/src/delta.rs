//! Streaming snapshot comparison with a fast `memchr`-based `"id"` extractor
//! (`serde_json` fallback), 24-byte packed entries using an identity hasher on
//! `(id >> 64) as u64`, gzip magic-byte sniffing, deterministic last-wins
//! handling for duplicate IDs in `fresh`, and Rayon-parallel chunk hashing.
//! Only the caller publishes the `.tmp` file.
use crate::err;
use flate2::read::MultiGzDecoder;
use memchr::{memchr2, memchr3, memmem};
use napi::Result;
use napi_derive::napi;
use rayon::prelude::*;
use serde::Deserialize;
use std::{
    borrow::Cow,
    collections::HashMap,
    fs::File,
    hash::{BuildHasherDefault, Hash, Hasher},
    io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
};
use xxhash_rust::xxh3::{xxh3_128, xxh3_64};

const SHARDS: usize = 256;
const IO_BUF: usize = 256 * 1024;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
const BATCH_LINES: usize = 16_384;

/// Reserve top 2 bits of the 64-bit record digest to track duplicate IDs in
/// `fresh` without expanding map entries past 24 bytes.
const TAG_SHIFT: u32 = 62;
const DIGEST_MASK: u64 = (1u64 << TAG_SHIFT) - 1;
const TAG_MASK: u64 = 0b11u64 << TAG_SHIFT;
const TAG_SNAP_UNSEEN: u64 = 0b00u64 << TAG_SHIFT;
const TAG_SNAP_SEEN: u64 = 0b01u64 << TAG_SHIFT;
const TAG_FRESH_ONLY: u64 = 0b10u64 << TAG_SHIFT;

/// 16-byte align-8 wrapper around `u128` so `(DocId, u64)` packs to 24 bytes
/// (matching `[u64; 3]`, 25% smaller than `(u128, u64)` which pads to 32 bytes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DocId([u64; 2]);

impl DocId {
    #[inline]
    fn from_u128(id: u128) -> Self {
        Self([id as u64, (id >> 64) as u64])
    }

    #[inline]
    fn shard(self) -> usize {
        self.0[0] as u8 as usize
    }
}

impl Hash for DocId {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        // High 64 bits are independent from the low 8-bit shard index.
        state.write_u64(self.0[1]);
    }
}

#[derive(Default)]
struct HiIdHasher(u64);

impl Hasher for HiIdHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("HiIdHasher only hashes DocId via write_u64");
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

type ShardMap = HashMap<DocId, u64, BuildHasherDefault<HiIdHasher>>;

#[derive(Deserialize)]
struct Document<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
}

#[napi(object)]
pub struct Delta {
    pub fresh: u32,
    pub added: u32,
    pub changed: u32,
    pub deleted: u32,
}

#[inline]
fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n') {
        i += 1;
    }
    i
}

#[inline]
fn scan_plain_json_string(bytes: &[u8], quote_pos: usize) -> Option<(&[u8], usize)> {
    let rest = bytes.get(quote_pos + 1..)?;
    let hit = memchr2(b'"', b'\\', rest)?;
    if rest[hit] == b'\\' {
        return None;
    }
    let inner = &rest[..hit];
    Some((inner, quote_pos + 1 + hit + 1))
}

/// Skip a JSON value starting at `pos` using SIMD `memchr` scans; returns `None`
/// on escapes or unexpected structure so the caller falls back to `serde_json`.
fn skip_json_value(bytes: &[u8], pos: usize) -> Option<usize> {
    let first = *bytes.get(pos)?;
    match first {
        b'"' => {
            let (_, end) = scan_plain_json_string(bytes, pos)?;
            Some(end)
        }
        b'{' | b'[' => {
            let mut i = pos + 1;
            let mut depth = 1usize;
            while i < bytes.len() {
                let hit = memchr3(b'"', b'{', b'}', &bytes[i..])?;
                let p = i + hit;
                match bytes[p] {
                    b'"' => {
                        let (_, end) = scan_plain_json_string(bytes, p)?;
                        i = end;
                    }
                    b'{' => {
                        depth += 1;
                        i = p + 1;
                    }
                    b'}' => {
                        depth -= 1;
                        i = p + 1;
                        if depth == 0 && first == b'{' {
                            return Some(i);
                        }
                    }
                    _ => unreachable!(),
                }
                if first == b'[' {
                    // For arrays, fall back cleanly if nested brackets appear.
                    return None;
                }
            }
            None
        }
        _ => {
            let rel = memchr2(b',', b'}', &bytes[pos..])?;
            Some(pos + rel)
        }
    }
}

/// Fast `memchr`-based top-level string `"id"` extractor. Falls back to `None`
/// on escapes, duplicate `"id"` occurrences, nested arrays, or malformed lines.
fn extract_id_fast(line: &[u8]) -> Option<&str> {
    let start = skip_ws(line, 0);
    let mut end = line.len();
    while end > start && matches!(line[end - 1], b' ' | b'\t' | b'\r' | b'\n') {
        end -= 1;
    }
    let slice = line.get(start..end)?;
    if slice.len() < 7 || slice[0] != b'{' || slice[slice.len() - 1] != b'}' {
        return None;
    }

    let mut i = skip_ws(slice, 1);
    while i < slice.len() {
        if slice[i] == b'}' {
            return None;
        }
        if slice[i] != b'"' {
            return None;
        }
        let (key, after_key) = scan_plain_json_string(slice, i)?;
        let colon = skip_ws(slice, after_key);
        if slice.get(colon) != Some(&b':') {
            return None;
        }
        let val_start = skip_ws(slice, colon + 1);
        if key == b"id" {
            if slice.get(val_start) != Some(&b'"') {
                return None;
            }
            let (raw_id, after_val) = scan_plain_json_string(slice, val_start)?;
            if raw_id.is_empty() || !raw_id.iter().all(|&b| b >= 0x20) {
                return None;
            }
            // Fall back to serde_json if another `"id"` token appears later
            // (matches serde_json's duplicate-field rejection).
            if memmem::find(&slice[after_val..], b"\"id\"").is_some() {
                return None;
            }
            return std::str::from_utf8(raw_id).ok();
        }
        let after_val = skip_json_value(slice, val_start)?;
        let sep = skip_ws(slice, after_val);
        match slice.get(sep) {
            Some(b',') => i = skip_ws(slice, sep + 1),
            _ => return None,
        }
    }
    None
}

fn extract_id(line: &[u8]) -> Result<Cow<'_, str>> {
    if let Some(id) = extract_id_fast(line) {
        return Ok(Cow::Borrowed(id));
    }
    let doc: Document<'_> = serde_json::from_slice(line).map_err(err)?;
    if doc.id.is_empty() {
        return Err(err("Missing document id"));
    }
    Ok(doc.id)
}

fn open_reader(path: &str) -> Result<BufReader<Box<dyn Read>>> {
    let mut f = File::open(path).map_err(err)?;
    let mut magic = [0u8; 2];
    let n = f.read(&mut magic).map_err(err)?;
    f.seek(SeekFrom::Start(0)).map_err(err)?;
    let is_gz = n == 2 && magic == [0x1f, 0x8b];
    let r: Box<dyn Read> = if is_gz {
        Box::new(MultiGzDecoder::new(f))
    } else {
        Box::new(f)
    };
    Ok(BufReader::with_capacity(IO_BUF, r))
}

fn for_each_line_hashed(
    path: &str,
    mut visit: impl FnMut(usize, DocId, u64, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut input = open_reader(path)?;
    let mut arena: Vec<u8> = Vec::with_capacity(BATCH_BYTES);
    let mut spans: Vec<(usize, usize)> = Vec::with_capacity(BATCH_LINES);
    let mut line_idx = 0usize;
    let mut eof = false;

    while !eof {
        arena.clear();
        spans.clear();
        while spans.len() < BATCH_LINES && arena.len() < BATCH_BYTES {
            let start = arena.len();
            let n = input.read_until(b'\n', &mut arena).map_err(err)?;
            if n == 0 {
                eof = true;
                break;
            }
            let mut end = arena.len();
            if end > start && arena[end - 1] == b'\n' {
                end -= 1;
            }
            if end > start && arena[end - 1] == b'\r' {
                end -= 1;
            }
            if end == start {
                arena.truncate(start);
                continue;
            }
            arena.truncate(end);
            spans.push((start, end));
        }
        if spans.is_empty() {
            break;
        }
        let hashed: Vec<Result<(DocId, u64)>> = if spans.len() >= 64 {
            spans
                .par_iter()
                .map(|&(start, end)| {
                    let line = &arena[start..end];
                    let id = extract_id(line)?;
                    Ok((
                        DocId::from_u128(xxh3_128(id.as_bytes())),
                        xxh3_64(line) & DIGEST_MASK,
                    ))
                })
                .collect()
        } else {
            spans
                .iter()
                .map(|&(start, end)| {
                    let line = &arena[start..end];
                    let id = extract_id(line)?;
                    Ok((
                        DocId::from_u128(xxh3_128(id.as_bytes())),
                        xxh3_64(line) & DIGEST_MASK,
                    ))
                })
                .collect()
        };
        for (&(start, end), entry) in spans.iter().zip(hashed) {
            let (doc_id, digest) = entry?;
            visit(line_idx, doc_id, digest, &arena[start..end])?;
            line_idx += 1;
        }
    }
    Ok(())
}

fn new_shards() -> Vec<ShardMap> {
    (0..SHARDS)
        .map(|_| HashMap::with_hasher(BuildHasherDefault::<HiIdHasher>::default()))
        .collect()
}

pub fn compute_delta(snapshot: &str, fresh: &str, temporary: &str) -> Result<Delta> {
    let mut old = new_shards();
    for_each_line_hashed(snapshot, |_idx, id, digest, _| {
        old[id.shard()].insert(id, digest | TAG_SNAP_UNSEEN);
        Ok(())
    })?;

    let mut out = BufWriter::with_capacity(IO_BUF, File::create(temporary).map_err(err)?);
    let mut stats = Delta {
        fresh: 0,
        added: 0,
        changed: 0,
        deleted: 0,
    };
    let mut dup_last_line: HashMap<DocId, usize, BuildHasherDefault<HiIdHasher>> =
        HashMap::with_hasher(BuildHasherDefault::<HiIdHasher>::default());

    for_each_line_hashed(fresh, |line_idx, id, digest, line| {
        stats.fresh = stats
            .fresh
            .checked_add(1)
            .ok_or_else(|| err("Too many documents"))?;
        let shard = &mut old[id.shard()];
        match shard.get_mut(&id) {
            None => {
                shard.insert(id, digest | TAG_FRESH_ONLY);
                stats.added += 1;
                out.write_all(line).map_err(err)?;
                out.write_all(b"\n").map_err(err)?;
            }
            Some(entry) => {
                let tag = *entry & TAG_MASK;
                if tag == TAG_SNAP_UNSEEN {
                    let snap_digest = *entry & DIGEST_MASK;
                    *entry = snap_digest | TAG_SNAP_SEEN;
                    if digest != snap_digest {
                        stats.changed += 1;
                        out.write_all(line).map_err(err)?;
                        out.write_all(b"\n").map_err(err)?;
                    }
                } else {
                    // Duplicate ID encountered in `fresh`; record its final line
                    // index and re-emit deterministically with last-wins semantics.
                    dup_last_line.insert(id, line_idx);
                }
            }
        }
        Ok(())
    })?;

    if !dup_last_line.is_empty() {
        // Restore snapshot-only state and run a deterministic last-wins pass.
        for shard in &mut old {
            shard.retain(|_, v| {
                if (*v & TAG_MASK) == TAG_FRESH_ONLY {
                    false
                } else {
                    *v &= DIGEST_MASK; // TAG_SNAP_UNSEEN
                    true
                }
            });
        }
        let mut file = out.into_inner().map_err(err)?;
        file.set_len(0).map_err(err)?;
        file.seek(SeekFrom::Start(0)).map_err(err)?;
        out = BufWriter::with_capacity(IO_BUF, file);
        stats = Delta {
            fresh: 0,
            added: 0,
            changed: 0,
            deleted: 0,
        };
        for_each_line_hashed(fresh, |line_idx, id, digest, line| {
            stats.fresh = stats
                .fresh
                .checked_add(1)
                .ok_or_else(|| err("Too many documents"))?;
            if let Some(&last_idx) = dup_last_line.get(&id) {
                if line_idx != last_idx {
                    return Ok(());
                }
            }
            let shard = &mut old[id.shard()];
            match shard.get_mut(&id) {
                None => {
                    stats.added += 1;
                    out.write_all(line).map_err(err)?;
                    out.write_all(b"\n").map_err(err)?;
                }
                Some(entry) => {
                    let snap_digest = *entry & DIGEST_MASK;
                    *entry = snap_digest | TAG_SNAP_SEEN;
                    if digest != snap_digest {
                        stats.changed += 1;
                        out.write_all(line).map_err(err)?;
                        out.write_all(b"\n").map_err(err)?;
                    }
                }
            }
            Ok(())
        })?;
    }

    out.flush().map_err(err)?;
    let deleted: usize = old
        .iter()
        .map(|s| {
            s.values()
                .filter(|&&v| (v & TAG_MASK) == TAG_SNAP_UNSEEN)
                .count()
        })
        .sum();
    stats.deleted = u32::try_from(deleted).map_err(err)?;
    Ok(stats)
}

#[napi]
pub fn corpus_delta(snapshot: String, fresh: String, temporary: String) -> Result<Delta> {
    compute_delta(&snapshot, &fresh, &temporary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_path(name: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("rangefind_delta_{}_{}_{}", std::process::id(), n, name))
    }

    #[test]
    fn packed_entry_is_24_bytes() {
        assert_eq!(std::mem::size_of::<DocId>(), 16);
        assert_eq!(std::mem::align_of::<DocId>(), 8);
        assert_eq!(std::mem::size_of::<(DocId, u64)>(), 24);
    }

    #[test]
    fn fast_id_extractor_matches_serde_fallback() {
        assert_eq!(extract_id_fast(br#"{"id":"abc","title":"hello"}"#), Some("abc"));
        assert_eq!(extract_id_fast(br#" { "id" : "sp" , "v" : 1 } "#), Some("sp"));
        assert_eq!(
            extract_id_fast(br#"{"title":"no id here","id":"late"}"#),
            Some("late")
        );
        assert_eq!(
            extract_id_fast(br#"{"meta":{"id":"wrong"},"id":"real"}"#),
            Some("real")
        );
        // Must fall back to serde_json on escaped IDs, duplicate `"id"`, empty/non-string IDs.
        assert_eq!(extract_id_fast(br#"{"id":"a\"b"}"#), None);
        assert_eq!(extract_id(br#"{"id":"a\"b"}"#).unwrap(), r#"a"b"#);
        assert_eq!(extract_id_fast(br#"{"id":"first","id":"second"}"#), None);
        assert!(extract_id(br#"{"id":"first","id":"second"}"#).is_err());
        assert!(extract_id(br#"{"id":""}"#).is_err());
        assert!(extract_id(br#"{"id":123}"#).is_err());
        assert!(extract_id(br#"{"title":"missing"}"#).is_err());
        // Nested `"id"` text in string fallback still yields real id.
        assert_eq!(
            extract_id(br#"{"text":"say \"id\":\"fake\"","id":"real"}"#).unwrap(),
            "real"
        );
    }

    #[test]
    fn sniffs_gzip_magic_bytes_regardless_of_extension() {
        let snap = temp_path("snap.bin");
        let fresh = temp_path("fresh.ndjson");
        let out = temp_path("delta.ndjson");
        // Write gzipped data without a `.gz` suffix for BOTH snapshot and fresh.
        {
            let f = File::create(&snap).unwrap();
            let mut enc = GzEncoder::new(f, Compression::fast());
            enc.write_all(b"{\"id\":\"a\",\"v\":1}\n{\"id\":\"b\",\"v\":1}\n")
                .unwrap();
            enc.finish().unwrap();
        }
        {
            let f = File::create(&fresh).unwrap();
            let mut enc = GzEncoder::new(f, Compression::fast());
            enc.write_all(b"{\"id\":\"a\",\"v\":1}\n{\"id\":\"b\",\"v\":2}\n{\"id\":\"c\",\"v\":1}\n")
                .unwrap();
            enc.finish().unwrap();
        }
        let d = compute_delta(
            &snap.to_string_lossy(),
            &fresh.to_string_lossy(),
            &out.to_string_lossy(),
        )
        .unwrap();
        assert_eq!((d.fresh, d.added, d.changed, d.deleted), (3, 1, 1, 0));
        let delta_text = std::fs::read_to_string(&out).unwrap();
        assert_eq!(
            delta_text,
            "{\"id\":\"b\",\"v\":2}\n{\"id\":\"c\",\"v\":1}\n"
        );
        let _ = std::fs::remove_file(snap);
        let _ = std::fs::remove_file(fresh);
        let _ = std::fs::remove_file(out);
    }

    #[test]
    fn duplicate_ids_in_fresh_are_deterministic_last_wins() {
        let snap = temp_path("dup_snap.ndjson");
        let fresh = temp_path("dup_fresh.ndjson");
        let out = temp_path("dup_out.ndjson");
        std::fs::write(&snap, "{\"id\":\"a\",\"v\":1}\n{\"id\":\"gone\",\"v\":1}\n").unwrap();
        // `a` appears as v2 then reverts to v1 -> net unchanged!
        // `new` appears twice -> net 1 added with v2.
        std::fs::write(
            &fresh,
            "{\"id\":\"a\",\"v\":2}\n{\"id\":\"new\",\"v\":1}\n{\"id\":\"a\",\"v\":1}\n{\"id\":\"new\",\"v\":2}\n",
        )
        .unwrap();
        let d = compute_delta(
            &snap.to_string_lossy(),
            &fresh.to_string_lossy(),
            &out.to_string_lossy(),
        )
        .unwrap();
        assert_eq!((d.fresh, d.added, d.changed, d.deleted), (4, 1, 0, 1));
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            "{\"id\":\"new\",\"v\":2}\n"
        );

        // Now `a` appears as v1 then v2 -> net 1 changed with v2.
        std::fs::write(&fresh, "{\"id\":\"a\",\"v\":1}\n{\"id\":\"a\",\"v\":2}\n").unwrap();
        let d2 = compute_delta(
            &snap.to_string_lossy(),
            &fresh.to_string_lossy(),
            &out.to_string_lossy(),
        )
        .unwrap();
        assert_eq!((d2.fresh, d2.added, d2.changed, d2.deleted), (2, 0, 1, 1));
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            "{\"id\":\"a\",\"v\":2}\n"
        );
        let _ = std::fs::remove_file(snap);
        let _ = std::fs::remove_file(fresh);
        let _ = std::fs::remove_file(out);
    }

    #[test]
    fn handles_concatenated_gzip_members() {
        let snap = temp_path("multi_snap.bin");
        let fresh = temp_path("multi_fresh.bin");
        let out = temp_path("multi_out.ndjson");
        {
            let mut f = File::create(&snap).unwrap();
            let mut e1 = GzEncoder::new(&mut f, Compression::fast());
            e1.write_all(b"{\"id\":\"m1\",\"v\":1}\n").unwrap();
            e1.finish().unwrap();
            let mut e2 = GzEncoder::new(&mut f, Compression::fast());
            e2.write_all(b"{\"id\":\"m2\",\"v\":1}\n").unwrap();
            e2.finish().unwrap();
        }
        std::fs::write(&fresh, "{\"id\":\"m1\",\"v\":1}\n{\"id\":\"m2\",\"v\":2}\n").unwrap();
        let d = compute_delta(
            &snap.to_string_lossy(),
            &fresh.to_string_lossy(),
            &out.to_string_lossy(),
        )
        .unwrap();
        assert_eq!((d.fresh, d.added, d.changed, d.deleted), (2, 0, 1, 0));
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "{\"id\":\"m2\",\"v\":2}\n");
        let _ = std::fs::remove_file(snap);
        let _ = std::fs::remove_file(fresh);
        let _ = std::fs::remove_file(out);
    }

    #[test]
    fn parallel_chunk_delta_preserves_order() {
        let snap = temp_path("par_snap.ndjson");
        let fresh = temp_path("par_fresh.ndjson");
        let out = temp_path("par_out.ndjson");
        let mut snap_buf = String::new();
        let mut fresh_buf = String::new();
        let mut expected = String::new();
        for i in 0..500u32 {
            snap_buf.push_str(&format!("{{\"id\":\"doc-{i}\",\"v\":1}}\n"));
            if i % 10 == 0 {
                let line = format!("{{\"id\":\"doc-{i}\",\"v\":2}}\n");
                fresh_buf.push_str(&line);
                expected.push_str(&line);
            } else if i % 10 == 1 {
                // deleted
            } else {
                fresh_buf.push_str(&format!("{{\"id\":\"doc-{i}\",\"v\":1}}\n"));
            }
        }
        std::fs::write(&snap, snap_buf).unwrap();
        std::fs::write(&fresh, fresh_buf).unwrap();
        let d = compute_delta(
            &snap.to_string_lossy(),
            &fresh.to_string_lossy(),
            &out.to_string_lossy(),
        )
        .unwrap();
        assert_eq!((d.fresh, d.added, d.changed, d.deleted), (450, 0, 50, 50));
        assert_eq!(std::fs::read_to_string(&out).unwrap(), expected);
        let _ = std::fs::remove_file(snap);
        let _ = std::fs::remove_file(fresh);
        let _ = std::fs::remove_file(out);
    }
}
