//! Binary formats, reusable thread-local Zstd/gzip compressors, pre-sized
//! range-pack archives, columnar `RFPC` v4 doc pages with per-corpus trained
//! Zstd dictionaries, and front-coded `rfdir-v2` directories with Bloom filters.
use anyhow::{ensure, Context, Result};
use libdeflater::{CompressionLvl, Compressor as DeflateCompressor};
use rangefind::codec::{
    binary::*,
    doc_pages::{encode_doc_page_v4, DOC_PAGE_V4_ENCODING},
    object_store::xxh3_64,
};
use rangefind::util::jsstr::fnv1a16;
use rayon::prelude::*;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

pub const DOC_PAGE_SIZE: usize = 32;
pub const ZSTD_LEVEL: i32 = 6;
const ZSTD_DICT_MAX_BYTES: usize = 32 * 1024;
const ZSTD_DICT_MIN_DOCS: usize = 64;
const ZSTD_DICT_SAMPLE_BYTES_LIMIT: usize = 4 << 20;

thread_local! {
    static ZSTD_CTX: RefCell<zstd::zstd_safe::CCtx<'static>> =
        RefCell::new(zstd::zstd_safe::CCtx::create());
    static ZSTD_DICT_CTX: RefCell<(u64, zstd::zstd_safe::CCtx<'static>)> =
        RefCell::new((0, zstd::zstd_safe::CCtx::create()));
    static GZIP_CTX: RefCell<DeflateCompressor> =
        RefCell::new(DeflateCompressor::new(CompressionLvl::new(6).expect("valid level")));
}

#[inline]
pub fn number(bytes: &mut Vec<u8>, mut n: usize) {
    loop {
        let low = (n & 127) as u8;
        n >>= 7;
        bytes.push(if n == 0 { low } else { low | 128 });
        if n == 0 {
            return;
        }
    }
}

#[inline]
pub fn number_u64(bytes: &mut Vec<u8>, mut n: u64) {
    loop {
        let low = (n & 127) as u8;
        n >>= 7;
        bytes.push(if n == 0 { low } else { low | 128 });
        if n == 0 {
            return;
        }
    }
}

#[inline]
pub fn ints(bytes: &mut Vec<u8>, values: &[usize]) {
    for &n in values {
        number(bytes, n);
    }
}

#[inline]
pub fn string(bytes: &mut Vec<u8>, s: &str) {
    number(bytes, s.len());
    bytes.extend_from_slice(s.as_bytes());
}

/// Shared prefix measured in UTF-16 code units along with its exact UTF-8 byte
/// length, guaranteeing we never split a UTF-16 surrogate pair or UTF-8 char.
pub fn common_prefix_utf16(prev: &str, curr: &str) -> (usize, usize) {
    let mut u16_len = 0usize;
    let mut u8_len = 0usize;
    for (a, b) in prev.chars().zip(curr.chars()) {
        if a != b {
            break;
        }
        u16_len += a.len_utf16();
        u8_len += a.len_utf8();
    }
    (u16_len, u8_len)
}

/// Shared prefix in raw UTF-8 bytes (used by `RFBT\x03`).
#[inline]
pub fn common_prefix_utf8(prev: &[u8], curr: &[u8]) -> usize {
    prev.iter().zip(curr.iter()).take_while(|(a, b)| a == b).count()
}

/// Compress bytes with a thread-local reusable `libdeflater` gzip compressor.
pub fn gzip(raw: &[u8]) -> Result<Vec<u8>> {
    GZIP_CTX.with(|cell| {
        let mut comp = cell.borrow_mut();
        let bound = comp.gzip_compress_bound(raw.len());
        let mut out = vec![0u8; bound];
        let written = comp
            .gzip_compress(raw, &mut out)
            .map_err(|e| anyhow::anyhow!("gzip compression failed: {e:?}"))?;
        out.truncate(written);
        Ok(out)
    })
}

/// Compress bytes with a thread-local reusable Zstd `CCtx` (no dictionary).
pub fn zstd_compress(raw: &[u8]) -> Result<Vec<u8>> {
    zstd_compress_level(raw, ZSTD_LEVEL)
}

pub fn zstd_compress_level(raw: &[u8], level: i32) -> Result<Vec<u8>> {
    ZSTD_CTX.with(|cell| {
        let mut ctx = cell.borrow_mut();
        let bound = zstd::zstd_safe::compress_bound(raw.len());
        let mut out = vec![0u8; bound];
        let written = ctx
            .compress(&mut out, raw, level)
            .map_err(|code| anyhow::anyhow!("zstd compression failed (code {code})"))?;
        out.truncate(written);
        Ok(out)
    })
}

/// Compress bytes with a thread-local reusable Zstd `CCtx` loaded with `dict`.
pub fn zstd_compress_with_dict(raw: &[u8], dict_id: u64, dict: &[u8], level: i32) -> Result<Vec<u8>> {
    ZSTD_DICT_CTX.with(|cell| {
        let mut guard = cell.borrow_mut();
        if guard.0 != dict_id {
            guard
                .1
                .load_dictionary(dict)
                .map_err(|code| anyhow::anyhow!("zstd load_dictionary failed (code {code})"))?;
            guard.0 = dict_id;
        }
        let _ = guard
            .1
            .set_parameter(zstd::zstd_safe::CParameter::CompressionLevel(level));
        let bound = zstd::zstd_safe::compress_bound(raw.len());
        let mut out = vec![0u8; bound];
        let written = guard
            .1
            .compress2(&mut out, raw)
            .map_err(|code| anyhow::anyhow!("zstd dict compression failed (code {code})"))?;
        out.truncate(written);
        Ok(out)
    })
}

#[derive(Clone, Copy)]
enum PackCompression {
    Zstd,
    Gzip,
}

#[derive(Clone)]
pub struct Member {
    pub file: usize,
    pub at: usize,
    pub length: usize,
    pub raw: usize,
    pub xxh3: u64,
    pub digest: [u8; 32],
}

pub struct Archive {
    folder: PathBuf,
    limit: usize,
    bytes: Vec<u8>,
    names: Vec<String>,
    compression: PackCompression,
    compute_sha256: bool,
}

impl Archive {
    /// Rangefind 2.0 default: Zstd packs with fast `xxh3-64` checksums.
    pub fn new(folder: PathBuf, limit: usize) -> Result<Self> {
        Self::with_mode(folder, limit, PackCompression::Zstd, false)
    }

    /// Zstd archive that also computes SHA-256 per member (for `RFPG` v1 doc page pointers).
    pub fn new_zstd_sha256(folder: PathBuf, limit: usize) -> Result<Self> {
        Self::with_mode(folder, limit, PackCompression::Zstd, true)
    }

    /// Gzip archive with SHA-256 per member (used for `browserText`-compatible `RFPC` v4 pages
    /// so browsers hydrate with native `DecompressionStream("gzip")` and 0 WASM).
    pub fn new_gzip_sha256(folder: PathBuf, limit: usize) -> Result<Self> {
        Self::with_mode(folder, limit, PackCompression::Gzip, true)
    }

    fn with_mode(
        folder: PathBuf,
        limit: usize,
        compression: PackCompression,
        compute_sha256: bool,
    ) -> Result<Self> {
        fs::create_dir_all(&folder)?;
        let cap = limit.min(2 << 20);
        Ok(Self {
            folder,
            limit,
            bytes: Vec::with_capacity(cap),
            names: Vec::new(),
            compression,
            compute_sha256,
        })
    }

    fn ext(&self) -> &'static str {
        match self.compression {
            PackCompression::Zstd => "bin.zst",
            PackCompression::Gzip => "bin.gz",
        }
    }

    fn seal(&mut self) -> Result<()> {
        if !self.bytes.is_empty() {
            let hash = xxh3_64(&self.bytes);
            let name = format!("{:04}.{hash:016x}.{}", self.names.len(), self.ext());
            fs::write(self.folder.join(&name), &self.bytes)?;
            self.names.push(name);
            self.bytes.clear();
        }
        Ok(())
    }

    /// Compress `raw` and append it to the current pack file.
    pub fn insert(&mut self, data: &[u8]) -> Result<Member> {
        let member = match self.compression {
            PackCompression::Zstd => zstd_compress(data)?,
            PackCompression::Gzip => gzip(data)?,
        };
        self.insert_compressed(member, data.len())
    }

    /// Append an already-compressed member (e.g. parallel Rayon output) without re-compressing.
    pub fn insert_compressed(&mut self, member: Vec<u8>, raw_len: usize) -> Result<Member> {
        if !self.bytes.is_empty() && self.bytes.len() + member.len() > self.limit {
            self.seal()?;
        }
        let xxh3 = xxh3_64(&member);
        let digest = if self.compute_sha256 {
            Sha256::digest(&member).into()
        } else {
            [0u8; 32]
        };
        let ptr = Member {
            file: self.names.len(),
            at: self.bytes.len(),
            length: member.len(),
            raw: raw_len,
            xxh3,
            digest,
        };
        self.bytes.extend_from_slice(&member);
        Ok(ptr)
    }

    pub fn finish(mut self) -> Result<Vec<String>> {
        self.seal()?;
        Ok(self.names)
    }
}

fn collect_doc_fields(docs: &[Value]) -> Vec<String> {
    let mut extras = BTreeSet::new();
    for doc in docs {
        if let Some(obj) = doc.as_object() {
            for key in obj.keys() {
                if !matches!(key.as_str(), "index" | "id" | "url" | "title") {
                    extras.insert(key.clone());
                }
            }
        }
    }
    let mut fields = Vec::with_capacity(3 + extras.len());
    for fixed in ["id", "url", "title"] {
        if docs.iter().any(|d| d.get(fixed).is_some()) {
            fields.push(fixed.to_owned());
        }
    }
    fields.extend(extras);
    fields
}

fn train_zstd_dict(raw_pages: &[Vec<u8>]) -> Option<Vec<u8>> {
    if raw_pages.len() < 2 {
        return None;
    }
    let total_bytes: usize = raw_pages.iter().map(Vec::len).sum();
    if total_bytes < 4096 {
        return None;
    }
    let step = (raw_pages.len() / 256).max(1);
    let mut samples: Vec<&[u8]> = Vec::new();
    let mut budget = ZSTD_DICT_SAMPLE_BYTES_LIMIT;
    for page in raw_pages.iter().step_by(step) {
        if page.len() > budget {
            break;
        }
        budget -= page.len();
        samples.push(page.as_slice());
    }
    if samples.len() < 2 {
        return None;
    }
    let target = (total_bytes / 16).clamp(1024, ZSTD_DICT_MAX_BYTES);
    let dict = zstd::dict::from_samples(&samples, target).ok()?;
    if dict.len() >= 128 && dict.len() * 4 < total_bytes {
        Some(dict)
    } else {
        None
    }
}

/// Emit columnar binary **`RFPC` v4** doc pages (32 docs/page).
/// When `browser_gzip` is true, pages use `libdeflater` gzip so zero-WASM
/// `compactReader` can hydrate pages via native `DecompressionStream("gzip")`.
/// Otherwise uses a trained per-corpus Zstd dictionary when `rows.len() >= 64`
/// (plain Zstd when smaller).
pub fn documents(out: &Path, rows: &[Value], limit: usize, browser_gzip: bool) -> Result<Value> {
    let fields = collect_doc_fields(rows);
    let page_chunks: Vec<&[Value]> = rows.chunks(DOC_PAGE_SIZE).collect();
    let raw_pages: Vec<Vec<u8>> = page_chunks
        .par_iter()
        .map(|chunk| {
            encode_doc_page_v4(chunk, &fields).map_err(|e| anyhow::anyhow!("{e}"))
        })
        .collect::<Result<_>>()?;

    let (dict_meta, compressed_pages, mut archive, compression_name) = if browser_gzip {
        let comp: Vec<Vec<u8>> = raw_pages
            .par_iter()
            .map(|raw| gzip(raw))
            .collect::<Result<_>>()?;
        let arch = Archive::new_gzip_sha256(out.join("docs/page-packs"), limit)?;
        (None, comp, arch, "gzip")
    } else {
        let dict = if rows.len() >= ZSTD_DICT_MIN_DOCS {
            train_zstd_dict(&raw_pages)
        } else {
            None
        };
        let dm = if let Some(d) = dict {
            let id = xxh3_64(&d);
            let id_hex = format!("{id:016x}");
            let rel = format!("docs/rfpc-v4.{id_hex}.dict");
            fs::create_dir_all(out.join("docs"))?;
            fs::write(out.join(&rel), &d)?;
            Some((id, id_hex, rel, d))
        } else {
            None
        };
        let comp: Vec<Vec<u8>> = raw_pages
            .par_iter()
            .map(|raw| match &dm {
                Some((id, _, _, bytes)) => zstd_compress_with_dict(raw, *id, bytes, ZSTD_LEVEL),
                None => zstd_compress(raw),
            })
            .collect::<Result<_>>()?;
        let name = if dm.is_some() { "zstd-dict-v1" } else { "zstd" };
        let arch = Archive::new_zstd_sha256(out.join("docs/page-packs"), limit)?;
        (dm, comp, arch, name)
    };
    let mut table = Vec::with_capacity(32 + raw_pages.len() * 48);
    table.extend_from_slice(DOC_PAGE_POINTER_MAGIC);
    ints(&mut table, &[1, raw_pages.len(), 4, 4, 4, 4, 32, 48]);
    let data_offset = table.len();

    for (raw, comp) in raw_pages.iter().zip(compressed_pages) {
        let item = archive.insert_compressed(comp, raw.len())?;
        for field in [item.file, item.at, item.length, item.raw] {
            table.extend_from_slice(&u32::try_from(field).context("doc page pack overflow")?.to_le_bytes());
        }
        table.extend_from_slice(&item.digest);
    }

    let files = archive.finish()?;
    let ptr_hash = xxh3_64(&table);
    let ptr_hash_hex = format!("{ptr_hash:016x}");
    let ptr_path = format!("docs/page-pointers.{ptr_hash_hex}.bin");
    fs::write(out.join(&ptr_path), &table)?;

    let mut pages_obj = json!({
        "format": "rfdocpage-v1",
        "encoding": DOC_PAGE_V4_ENCODING,
        "compression": compression_name,
        "page_size": DOC_PAGE_SIZE,
        "packs_path": "docs/page-packs/",
        "fields": fields,
        "total": rows.len(),
        "packs": files.len(),
        "pointers": {
            "format": "rfdocpageptr-v1",
            "version": 1,
            "file": ptr_path,
            "content_hash": ptr_hash_hex,
            "pack_table": files,
            "dataOffset": data_offset,
            "count": raw_pages.len(),
            "recordBytes": 48,
            "checksum_bytes": 32,
            "widths": {"pack": 4, "offset": 4, "length": 4, "logicalLength": 4}
        }
    });
    if let Some((_, id_hex, rel, _)) = dict_meta {
        pages_obj["dictionary"] = json!(id_hex);
        pages_obj["dictionary_file"] = json!(rel);
    }

    Ok(json!({
        "storage": "range-pack-v1",
        "compression": compression_name,
        "packs": files.len(),
        "pages": pages_obj
    }))
}

fn build_bloom(keys: &[(String, Member)]) -> (u64, u64, Vec<u8>) {
    if keys.is_empty() {
        return (0, 0, Vec::new());
    }
    let bits_usize = (keys.len().saturating_mul(10)).max(64).next_multiple_of(8);
    if bits_usize >= (1usize << 31) {
        return (0, 0, Vec::new());
    }
    let bits = bits_usize as u64;
    let hashes = 7u64;
    let mut bytes = vec![0u8; bits_usize / 8];
    for (key, _) in keys {
        let h1 = fnv1a16(key, 0);
        let h2 = fnv1a16(key, 0x9e37_79b9) | 1;
        for i in 0..hashes {
            let bit = (h1.wrapping_add((i as u32).wrapping_mul(h2)) as u64) % bits;
            bytes[(bit >> 3) as usize] |= 1u8 << (bit & 7);
        }
    }
    (bits, hashes, bytes)
}

/// Emit front-coded `rfdir-v2` directory pages + compact Bloom filter + Zstd +
/// `xxh3-64` checksums.
pub fn directory(
    out: &Path,
    lane: &str,
    keys: Vec<(String, Member)>,
    files: Vec<String>,
) -> Result<Value> {
    let folder = out.join(lane).join("directory-pages");
    fs::create_dir_all(&folder)?;
    const PAGE: usize = 512;
    let page_count = keys.len().div_ceil(PAGE);
    let (bloom_bits, bloom_hashes, bloom_bytes) = build_bloom(&keys);

    let encoded_pages: Vec<(usize, String, String, usize, usize, String)> = keys
        .par_chunks(PAGE)
        .enumerate()
        .map(|(n, chunk)| {
            let mut page = Vec::with_capacity(chunk.len() * 32);
            page.extend_from_slice(DIRECTORY_PAGE_MAGIC);
            ints(&mut page, &[2, chunk.len()]);
            let mut prev = "";
            for (key, member) in chunk {
                ensure!(member.file < files.len(), "invalid archive reference");
                let (prefix_u16, prefix_u8) = common_prefix_utf16(prev, key);
                number(&mut page, prefix_u16);
                string(&mut page, &key[prefix_u8..]);
                ints(
                    &mut page,
                    &[member.file, member.at, member.length, member.raw],
                );
                string(&mut page, "xxh3-64");
                string(&mut page, &format!("{:016x}", member.xxh3));
                prev = key.as_str();
            }
            let compressed = zstd_compress(&page)?;
            let hash = xxh3_64(&compressed);
            let file = format!("{n:04}.{hash:016x}.bin.zst");
            fs::write(folder.join(&file), &compressed)?;
            Ok((
                n,
                chunk[0].0.clone(),
                chunk[chunk.len() - 1].0.clone(),
                chunk.len(),
                page.len(),
                file,
            ))
        })
        .collect::<Result<_>>()?;

    let mut root = Vec::with_capacity(64 + bloom_bytes.len() + page_count * 48);
    root.extend_from_slice(DIRECTORY_ROOT_MAGIC);
    ints(
        &mut root,
        &[
            2,
            keys.len(),
            page_count,
            bloom_bits as usize,
            bloom_hashes as usize,
            bloom_bytes.len(),
        ],
    );
    root.extend_from_slice(&bloom_bytes);
    for (_, first, last, count, raw_len, file) in encoded_pages {
        string(&mut root, &first);
        string(&mut root, &last);
        string(&mut root, &file);
        ints(&mut root, &[count, raw_len]);
    }
    let compressed_root = zstd_compress(&root)?;
    let root_hash = format!("{:016x}", xxh3_64(&compressed_root));
    let root_file = format!("{lane}/directory-root.{root_hash}.bin.zst");
    fs::write(out.join(&root_file), compressed_root)?;

    Ok(json!({
        "format": "rfdir-v2",
        "version": 2,
        "root": root_file,
        "root_hash": root_hash,
        "pages": format!("{lane}/directory-pages/"),
        "pack_table": files,
        "entries": keys.len(),
        "page_files": page_count
    }))
}
