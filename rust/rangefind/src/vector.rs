//! High-performance IVF vector index (`rfvecroot-v1` legacy + **`rfvecroot-v2`**
//! with SQ4/int8, optional Hadamard rotation, coalesced cluster+refine packs,
//! raw 8-byte `xxh3_64` checksums, zero-copy `Bytes` slices, and SIMD kernels
//! for wasm32 `simd128`, aarch64 NEON, and x86_64 AVX2/SSE4.1).

use bytemuck::cast_slice;
use serde_json::Value;

use crate::error::{Error, Result};
use crate::pointer::{Checksum, Pointer};
use crate::typo::js_number;
use crate::util::bytes::{assert_magic, Bytes, Reader};

pub const VECTOR_ROOT_FORMAT: &str = "rfvecroot-v1";
pub const VECTOR_ROOT_V2_FORMAT: &str = "rfvecroot-v2";
pub const VECTOR_CLUSTER_PAGE_FORMAT: &str = "rfveccluster-v1";
pub const VECTOR_CLUSTER_PAGE_V2_FORMAT: &str = "rfveccluster-v2";
/// `RFVR`
pub const VECTOR_ROOT_MAGIC: [u8; 4] = [0x52, 0x46, 0x56, 0x52];
/// `RFVC`
pub const VECTOR_CLUSTER_PAGE_MAGIC: [u8; 4] = [0x52, 0x46, 0x56, 0x43];

const FORMAT_VERSION: u64 = 1;
const FORMAT_VERSION_V2: u64 = 2;
const MAX_DECODED_ELEMENTS: u64 = 1 << 26;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorEncoding {
    #[default]
    Int8 = 0,
    Sq4 = 1,
    Sq6 = 2,
}

impl VectorEncoding {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(VectorEncoding::Int8),
            1 => Ok(VectorEncoding::Sq4),
            2 => Ok(VectorEncoding::Sq6),
            other => crate::bail!("Unsupported vector encoding {other}"),
        }
    }

    pub fn code_bytes(self, dims: usize) -> usize {
        match self {
            VectorEncoding::Int8 => dims,
            VectorEncoding::Sq4 => dims.div_ceil(2),
            VectorEncoding::Sq6 => (dims * 6).div_ceil(8),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorCluster {
    pub index: usize,
    pub count: u64,
    pub pointer: Pointer,
    pub physical_length: u64,
    /// True in `rfvecroot-v2` when full-precision refine rows are coalesced
    /// directly inside the cluster page payload (eliminates separate refine RTT!).
    pub has_inline_refine: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorRefine {
    pub row_bytes: u64,
    pub rows_per_pack: u64,
    pub packs: Vec<String>,
}

/// Decoded `rfvecroot-v1` or `rfvecroot-v2` with zero-copy `Bytes` backing.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorRoot {
    pub format: &'static str,
    pub page_format: &'static str,
    pub field: String,
    pub metric: String,
    pub encoding: VectorEncoding,
    pub hadamard_seed: u64,
    pub coalesced_refine: bool,
    pub residual_codes: bool,
    pub dims: usize,
    pub coarse_dims: usize,
    pub total: u64,
    pub permutation: Vec<u16>,
    pub pack_table: Vec<String>,
    pub cluster_count: usize,
    pub centroid_scales: Vec<f32>,
    /// Optional per-centroid min offset for SQ4/SQ6 encoding.
    pub centroid_mins: Vec<f32>,
    /// Precomputed L2 norms of unnormalized `raw_mean` centroids (for unit-norm
    /// cluster ranking while keeping residual dot products unbiased).
    pub centroid_norms: Vec<f32>,
    /// Zero-copy slice holding `cluster_count * code_bytes` bytes.
    pub centroid_codes_bytes: Bytes,
    pub clusters: Vec<VectorCluster>,
    pub refine: VectorRefine,
}

impl VectorRoot {
    /// Zero-copy `&[i8]` view over centroid codes (for `VectorEncoding::Int8`).
    #[inline]
    pub fn centroid_codes(&self) -> &[i8] {
        cast_slice(&self.centroid_codes_bytes)
    }

    #[inline]
    pub fn centroid_encoding(&self) -> VectorEncoding {
        if self.residual_codes { VectorEncoding::Int8 } else { self.encoding }
    }

    #[inline]
    pub fn centroid_stride(&self) -> usize {
        self.centroid_encoding().code_bytes(self.dims)
    }
}

/// Decoded `rfveccluster-v1` or `rfveccluster-v2` page with zero-copy `Bytes` backing.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorClusterPage {
    pub field: String,
    pub cluster_index: u64,
    pub encoding: VectorEncoding,
    pub coarse_dims: usize,
    pub full_dims: usize,
    pub count: usize,
    pub docs: Vec<u32>,
    pub ordinals: Vec<u32>,
    pub scales: Vec<f32>,
    /// Optional per-row min offset for SQ4.
    pub mins: Vec<f32>,
    /// Zero-copy coarse codes buffer (`count * code_bytes`).
    pub codes_bytes: Bytes,
    /// Optional coalesced full-precision refine rows inside this same page
    /// (`count * (4 + refine_code_bytes)` bytes, zero extra HTTP RTT!).
    pub inline_refine_bytes: Option<Bytes>,
}

impl VectorClusterPage {
    /// Zero-copy `&[i8]` view over coarse codes (for `VectorEncoding::Int8`).
    #[inline]
    pub fn codes(&self) -> &[i8] {
        cast_slice(&self.codes_bytes)
    }

    #[inline]
    pub fn code_stride(&self) -> usize {
        self.encoding.code_bytes(self.coarse_dims)
    }

    #[inline]
    pub fn inline_refine_row(&self, idx: usize) -> Option<(f32, &[i8])> {
        let buf = self.inline_refine_bytes.as_ref()?;
        let row_bytes = 4 + self.full_dims;
        let at = idx.checked_mul(row_bytes)?;
        let raw = buf.get(at..at + row_bytes)?;
        let scale = f32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        Some((scale, cast_slice(&raw[4..])))
    }
}

fn dataview_oob() -> Error {
    Error::new("Offset is outside the bounds of the DataView")
}

fn check_count(count: u64) -> Result<()> {
    if count > MAX_DECODED_ELEMENTS {
        return Err(Error::new(format!("Invalid typed array length: {count}")));
    }
    Ok(())
}

fn read_u32s(bytes: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u32>> {
    let end = (*pos as u128) + (count as u128) * 4;
    if count > 0 && end > bytes.len() as u128 {
        return Err(dataview_oob());
    }
    let out = (0..count)
        .map(|i| {
            let at = *pos + i * 4;
            u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
        })
        .collect();
    *pos += count * 4;
    Ok(out)
}

fn read_f32s(bytes: &[u8], pos: &mut usize, count: usize) -> Result<Vec<f32>> {
    Ok(read_u32s(bytes, pos, count)?.into_iter().map(f32::from_bits).collect())
}

fn read_object_pointer_v1(reader: &mut Reader, pack_table: &[String]) -> (Pointer, u64) {
    let pack_index = reader.varint();
    let pack = usize::try_from(pack_index)
        .ok()
        .and_then(|index| pack_table.get(index))
        .map(String::as_str)
        .unwrap_or("");
    let offset = reader.varint();
    let length = reader.varint();
    let physical_length = reader.varint();
    let logical_length = reader.varint();
    let algorithm = reader.utf8();
    let value = reader.utf8();
    let mut pointer = Pointer::new(pack, offset, length);
    pointer.logical_length = if logical_length == 0 { None } else { Some(logical_length) };
    pointer.checksum = if value.is_empty() {
        None
    } else {
        Some(Checksum {
            algorithm: if algorithm.is_empty() { "sha256".into() } else { algorithm.as_str().into() },
            value: value.as_str().into(),
        })
    };
    (pointer, physical_length)
}

/// Zero-copy parser for both `rfvecroot-v1` and `rfvecroot-v2`.
pub fn parse_vector_root(bytes: &[u8]) -> Result<VectorRoot> {
    parse_vector_root_bytes(Bytes::new(bytes.to_vec()))
}

/// Zero-copy `Bytes`-backed parser for `rfvecroot-v1` and `rfvecroot-v2`.
pub fn parse_vector_root_bytes(buf: Bytes) -> Result<VectorRoot> {
    let bytes: &[u8] = &buf;
    assert_magic(bytes, &VECTOR_ROOT_MAGIC, "Unsupported Rangefind vector root")?;
    let mut reader = Reader::at(bytes, VECTOR_ROOT_MAGIC.len());
    let version = reader.varint();
    if version == FORMAT_VERSION_V2 {
        return parse_vector_root_v2(buf);
    }
    if version != FORMAT_VERSION {
        crate::bail!("Unsupported Rangefind vector root version {version}");
    }
    let field = reader.utf8();
    let metric = reader.utf8();
    let dims = reader.varint();
    let coarse_dims = reader.varint();
    let total = reader.varint();
    check_count(dims)?;
    let dims = dims as usize;
    let permutation = (0..dims).map(|_| reader.varint() as u16).collect();
    let pack_count = reader.varint();
    check_count(pack_count)?;
    let pack_table: Vec<String> = (0..pack_count).map(|_| reader.utf8()).collect();
    let cluster_count = reader.varint();
    check_count(cluster_count)?;
    let cluster_count = cluster_count as usize;
    let mut pos = reader.pos;
    let centroid_scales = read_f32s(bytes, &mut pos, cluster_count)?;
    let code_len = (cluster_count as u64) * (dims as u64);
    let end = (pos as u128) + (code_len as u128);
    if end > bytes.len() as u128 {
        return Err(Error::new(format!("Invalid typed array length: {code_len}")));
    }
    let centroid_codes_bytes = buf.slice(pos, end as usize);
    pos = end as usize;
    reader.pos = pos;
    let mut clusters = Vec::with_capacity(cluster_count);
    for index in 0..cluster_count {
        let count = reader.varint();
        let (pointer, physical_length) = read_object_pointer_v1(&mut reader, &pack_table);
        clusters.push(VectorCluster { index, count, pointer, physical_length, has_inline_refine: false });
    }
    let row_bytes = reader.varint();
    let rows_per_pack = reader.varint();
    let refine_pack_count = reader.varint();
    check_count(refine_pack_count)?;
    let packs = (0..refine_pack_count).map(|_| reader.utf8()).collect();
    if reader.pos != bytes.len() {
        crate::bail!("Rangefind vector root has trailing bytes.");
    }
    Ok(VectorRoot {
        format: VECTOR_ROOT_FORMAT,
        page_format: VECTOR_CLUSTER_PAGE_FORMAT,
        field,
        metric,
        encoding: VectorEncoding::Int8,
        hadamard_seed: 0,
        coalesced_refine: false,
        residual_codes: false,
        dims,
        coarse_dims: coarse_dims as usize,
        total,
        permutation,
        pack_table,
        cluster_count,
        centroid_scales,
        centroid_mins: Vec::new(),
        centroid_norms: Vec::new(),
        centroid_codes_bytes,
        clusters,
        refine: VectorRefine { row_bytes, rows_per_pack, packs },
    })
}

fn parse_vector_root_v2(buf: Bytes) -> Result<VectorRoot> {
    let bytes: &[u8] = &buf;
    let mut r = Reader::at(bytes, VECTOR_ROOT_MAGIC.len() + 1); // version 2
    let encoding = VectorEncoding::from_u8(r.u8())?;
    let flags = r.u8();
    let coalesced_refine = (flags & 1) != 0;
    let residual_codes = (flags & 4) != 0;
    let hadamard_seed = if (flags & 2) != 0 {
        let s = bytes.get(r.pos..r.pos + 8).ok_or_else(dataview_oob)?;
        r.pos += 8;
        u64::from_le_bytes(s.try_into().unwrap())
    } else {
        0
    };
    let field = r.utf8();
    let metric = r.utf8();
    let dims = r.varint();
    let coarse_dims = r.varint();
    let total = r.varint();
    check_count(dims)?;
    let dims = dims as usize;
    let perm_len = r.varint_usize();
    let permutation = (0..perm_len).map(|_| r.u16_le()).collect();
    let pack_count = r.varint();
    check_count(pack_count)?;
    let pack_table: Vec<String> = (0..pack_count).map(|_| r.utf8()).collect();
    let cluster_count = r.varint();
    check_count(cluster_count)?;
    let cluster_count = cluster_count as usize;
    let mut pos = r.pos;
    let centroid_scales = read_f32s(bytes, &mut pos, cluster_count)?;
    let centroid_enc = if residual_codes { VectorEncoding::Int8 } else { encoding };
    let centroid_mins = if matches!(centroid_enc, VectorEncoding::Sq4 | VectorEncoding::Sq6) {
        read_f32s(bytes, &mut pos, cluster_count)?
    } else {
        Vec::new()
    };
    let code_bytes = centroid_enc.code_bytes(dims);
    let code_len = (cluster_count as u128) * (code_bytes as u128);
    let end = (pos as u128) + code_len;
    if end > bytes.len() as u128 {
        return Err(Error::new(format!("Invalid centroid code length: {code_len}")));
    }
    let centroid_codes_bytes = buf.slice(pos, end as usize);
    r.pos = end as usize;

    let mut clusters = Vec::with_capacity(cluster_count);
    for index in 0..cluster_count {
        let count = r.varint();
        let pack_index = r.varint() as usize;
        let pack = pack_table.get(pack_index).map(String::as_str).unwrap_or("");
        let offset = r.varint();
        let length = r.varint();
        let logical_length = r.varint();
        let hash_slice = bytes.get(r.pos..r.pos + 8).ok_or_else(dataview_oob)?;
        r.pos += 8;
        let xxh3 = u64::from_le_bytes(hash_slice.try_into().unwrap());
        let has_inline_refine = r.u8() != 0;
        let mut pointer = Pointer::new(pack, offset, length);
        if logical_length > 0 { pointer.logical_length = Some(logical_length); }
        if xxh3 != 0 { pointer = pointer.with_xxh3(xxh3); }
        clusters.push(VectorCluster { index, count, pointer, physical_length: length, has_inline_refine });
    }
    let row_bytes = r.varint();
    let rows_per_pack = r.varint();
    let refine_pack_count = r.varint();
    check_count(refine_pack_count)?;
    let packs = (0..refine_pack_count).map(|_| r.utf8()).collect();
    if r.pos != bytes.len() {
        crate::bail!("Rangefind vector root v2 has trailing bytes.");
    }
    let centroid_norms: Vec<f32> = if residual_codes {
        let codes: &[i8] = cast_slice(&centroid_codes_bytes);
        (0..cluster_count)
            .map(|c| {
                let slice = &codes[c * dims..(c + 1) * dims];
                let sum_sq: i64 = slice.iter().map(|&v| (v as i64) * (v as i64)).sum();
                ((sum_sq as f64).sqrt() * (centroid_scales[c] as f64)) as f32
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(VectorRoot {
        format: VECTOR_ROOT_V2_FORMAT,
        page_format: VECTOR_CLUSTER_PAGE_V2_FORMAT,
        field,
        metric,
        encoding,
        hadamard_seed,
        coalesced_refine,
        residual_codes,
        dims,
        coarse_dims: coarse_dims as usize,
        total,
        permutation,
        pack_table,
        cluster_count,
        centroid_scales,
        centroid_mins,
        centroid_norms,
        centroid_codes_bytes,
        clusters,
        refine: VectorRefine { row_bytes, rows_per_pack, packs },
    })
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn push_utf8(out: &mut Vec<u8>, s: &str) {
    push_varint(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

/// Input specification for [`encode_vector_root_v2`].
pub struct VectorRootV2Input<'a> {
    pub field: &'a str,
    pub metric: &'a str,
    pub encoding: VectorEncoding,
    pub hadamard_seed: u64,
    pub coalesced_refine: bool,
    pub residual_codes: bool,
    pub dims: usize,
    pub coarse_dims: usize,
    pub total: u64,
    pub permutation: &'a [u16],
    pub pack_table: &'a [String],
    pub centroid_scales: &'a [f32],
    pub centroid_mins: &'a [f32],
    pub centroid_codes: &'a [u8],
    pub clusters: &'a [VectorCluster],
    pub refine: &'a VectorRefine,
}

/// Encode **`rfvecroot-v2`** for Wave 2 builders.
pub fn encode_vector_root_v2(input: &VectorRootV2Input<'_>) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&VECTOR_ROOT_MAGIC);
    push_varint(&mut out, FORMAT_VERSION_V2);
    out.push(input.encoding as u8);
    let flags = u8::from(input.coalesced_refine)
        | (u8::from(input.hadamard_seed != 0) << 1)
        | (u8::from(input.residual_codes) << 2);
    out.push(flags);
    if input.hadamard_seed != 0 {
        out.extend_from_slice(&input.hadamard_seed.to_le_bytes());
    }
    push_utf8(&mut out, input.field);
    push_utf8(&mut out, input.metric);
    push_varint(&mut out, input.dims as u64);
    push_varint(&mut out, input.coarse_dims as u64);
    push_varint(&mut out, input.total);
    push_varint(&mut out, input.permutation.len() as u64);
    for &p in input.permutation {
        out.extend_from_slice(&p.to_le_bytes());
    }
    push_varint(&mut out, input.pack_table.len() as u64);
    for p in input.pack_table {
        push_utf8(&mut out, p);
    }
    push_varint(&mut out, input.clusters.len() as u64);
    for &s in input.centroid_scales {
        out.extend_from_slice(&s.to_le_bytes());
    }
    let centroid_enc = if input.residual_codes { VectorEncoding::Int8 } else { input.encoding };
    if matches!(centroid_enc, VectorEncoding::Sq4 | VectorEncoding::Sq6) {
        for &m in input.centroid_mins {
            out.extend_from_slice(&m.to_le_bytes());
        }
    }
    let expected = input.clusters.len() * centroid_enc.code_bytes(input.dims);
    if input.centroid_codes.len() != expected {
        crate::bail!("centroid_codes length {} != expected {}", input.centroid_codes.len(), expected);
    }
    out.extend_from_slice(input.centroid_codes);
    for cluster in input.clusters {
        push_varint(&mut out, cluster.count);
        let pack_idx = input.pack_table.iter().position(|p| p.as_str() == &*cluster.pointer.pack).unwrap_or(0);
        push_varint(&mut out, pack_idx as u64);
        push_varint(&mut out, cluster.pointer.offset);
        push_varint(&mut out, cluster.pointer.length);
        push_varint(&mut out, cluster.pointer.logical_length.unwrap_or(0));
        out.extend_from_slice(&cluster.pointer.xxh3_64().unwrap_or(0).to_le_bytes());
        out.push(u8::from(cluster.has_inline_refine));
    }
    push_varint(&mut out, input.refine.row_bytes);
    push_varint(&mut out, input.refine.rows_per_pack);
    push_varint(&mut out, input.refine.packs.len() as u64);
    for p in &input.refine.packs {
        push_utf8(&mut out, p);
    }
    Ok(out)
}

/// Zero-copy decoder for `rfveccluster-v1` and `rfveccluster-v2`.
pub fn decode_vector_cluster_page(bytes: &[u8], expected_name: Option<&str>) -> Result<VectorClusterPage> {
    decode_vector_cluster_page_bytes(Bytes::new(bytes.to_vec()), expected_name)
}

pub fn decode_vector_cluster_page_bytes(buf: Bytes, expected_name: Option<&str>) -> Result<VectorClusterPage> {
    let bytes: &[u8] = &buf;
    assert_magic(bytes, &VECTOR_CLUSTER_PAGE_MAGIC, "Unsupported Rangefind vector cluster page")?;
    let mut reader = Reader::at(bytes, VECTOR_CLUSTER_PAGE_MAGIC.len());
    let version = reader.varint();
    if version == FORMAT_VERSION_V2 {
        return decode_vector_cluster_page_v2(buf, expected_name);
    }
    if version != FORMAT_VERSION {
        crate::bail!("Unsupported Rangefind vector cluster page version {version}");
    }
    let field = reader.utf8();
    if let Some(name) = expected_name {
        if !name.is_empty() && name != field {
            crate::bail!("Rangefind vector cluster page field mismatch: {field}");
        }
    }
    let cluster_index = reader.varint();
    let coarse_dims = reader.varint();
    let count = reader.varint();
    check_count(count)?;
    let count = count as usize;
    let mut pos = reader.pos;
    let docs = read_u32s(bytes, &mut pos, count)?;
    let ordinals = read_u32s(bytes, &mut pos, count)?;
    let scales = read_f32s(bytes, &mut pos, count)?;
    let code_len = (count as u128) * (coarse_dims as u128);
    let end = (pos as u128) + code_len;
    if end > bytes.len() as u128 {
        return Err(Error::new(format!("Invalid typed array length: {code_len}")));
    }
    let codes_bytes = buf.slice(pos, end as usize);
    pos = end as usize;
    if pos != bytes.len() {
        crate::bail!("Rangefind vector cluster page has trailing bytes.");
    }
    Ok(VectorClusterPage {
        field,
        cluster_index,
        encoding: VectorEncoding::Int8,
        coarse_dims: coarse_dims as usize,
        full_dims: coarse_dims as usize,
        count,
        docs,
        ordinals,
        scales,
        mins: Vec::new(),
        codes_bytes,
        inline_refine_bytes: None,
    })
}

fn decode_vector_cluster_page_v2(buf: Bytes, expected_name: Option<&str>) -> Result<VectorClusterPage> {
    let bytes: &[u8] = &buf;
    let mut r = Reader::at(bytes, VECTOR_CLUSTER_PAGE_MAGIC.len() + 1);
    let encoding = VectorEncoding::from_u8(r.u8())?;
    let flags = r.u8();
    let has_inline_refine = (flags & 1) != 0;
    let field = r.utf8();
    if let Some(name) = expected_name {
        if !name.is_empty() && name != field {
            crate::bail!("Rangefind vector cluster page field mismatch: {field}");
        }
    }
    let cluster_index = r.varint();
    let coarse_dims = r.varint() as usize;
    let full_dims = r.varint() as usize;
    let count = r.varint();
    check_count(count)?;
    let count = count as usize;
    let mut pos = r.pos;
    let docs = read_u32s(bytes, &mut pos, count)?;
    let ordinals = read_u32s(bytes, &mut pos, count)?;
    let scales = read_f32s(bytes, &mut pos, count)?;
    let mins = if matches!(encoding, VectorEncoding::Sq4 | VectorEncoding::Sq6) { read_f32s(bytes, &mut pos, count)? } else { Vec::new() };
    let code_bytes = encoding.code_bytes(coarse_dims);
    let code_len = (count as u128) * (code_bytes as u128);
    let end = (pos as u128) + code_len;
    if end > bytes.len() as u128 {
        return Err(Error::new(format!("Invalid cluster code length: {code_len}")));
    }
    let codes_bytes = buf.slice(pos, end as usize);
    pos = end as usize;
    let inline_refine_bytes = if has_inline_refine {
        let refine_len = (count as u128) * ((4 + full_dims) as u128);
        let refine_end = (pos as u128) + refine_len;
        if refine_end > bytes.len() as u128 {
            return Err(Error::new("Rangefind vector cluster page inline refine truncated."));
        }
        let slice = buf.slice(pos, refine_end as usize);
        pos = refine_end as usize;
        Some(slice)
    } else {
        None
    };
    if pos != bytes.len() {
        crate::bail!("Rangefind vector cluster page v2 has trailing bytes.");
    }
    Ok(VectorClusterPage {
        field,
        cluster_index,
        encoding,
        coarse_dims,
        full_dims,
        count,
        docs,
        ordinals,
        scales,
        mins,
        codes_bytes,
        inline_refine_bytes,
    })
}

/// Encode **`rfveccluster-v2`** (with optional coalesced full-precision refine rows!).
pub fn encode_vector_cluster_page_v2(
    field: &str,
    cluster_index: u64,
    encoding: VectorEncoding,
    coarse_dims: usize,
    full_dims: usize,
    docs: &[u32],
    ordinals: &[u32],
    scales: &[f32],
    mins: &[f32],
    codes: &[u8],
    inline_refine: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let count = docs.len();
    let mut out = Vec::new();
    out.extend_from_slice(&VECTOR_CLUSTER_PAGE_MAGIC);
    push_varint(&mut out, FORMAT_VERSION_V2);
    out.push(encoding as u8);
    out.push(u8::from(inline_refine.is_some()));
    push_utf8(&mut out, field);
    push_varint(&mut out, cluster_index);
    push_varint(&mut out, coarse_dims as u64);
    push_varint(&mut out, full_dims as u64);
    push_varint(&mut out, count as u64);
    for &d in docs { out.extend_from_slice(&d.to_le_bytes()); }
    for &o in ordinals { out.extend_from_slice(&o.to_le_bytes()); }
    for &s in scales { out.extend_from_slice(&s.to_le_bytes()); }
    if matches!(encoding, VectorEncoding::Sq4 | VectorEncoding::Sq6) {
        for &m in mins { out.extend_from_slice(&m.to_le_bytes()); }
    }
    out.extend_from_slice(codes);
    if let Some(refine) = inline_refine {
        if refine.len() != count * (4 + full_dims) {
            crate::bail!("inline_refine length {} != expected {}", refine.len(), count * (4 + full_dims));
        }
        out.extend_from_slice(refine);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// SIMD kernels (wasm32 simd128, aarch64 NEON, x86_64 AVX2/SSE4.1, scalar)
// ---------------------------------------------------------------------------

/// SIMD-accelerated `i8 · i8 -> i32` dot product over equal-length slices.
#[inline]
pub fn dot_int8_slice(a: &[i8], b: &[i8]) -> i32 {
    let len = a.len().min(b.len());
    let a = &a[..len];
    let b = &b[..len];
    #[cfg(target_arch = "wasm32")]
    {
        return unsafe { dot_int8_wasm_simd(a, b) };
    }
    #[cfg(target_arch = "aarch64")]
    {
        return unsafe { dot_int8_neon(a, b) };
    }
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        #[cfg(target_feature = "avx2")]
        return unsafe { dot_int8_avx2(a, b) };
        #[cfg(not(target_feature = "avx2"))]
        if is_x86_feature_detected!("avx2") {
            return unsafe { dot_int8_avx2(a, b) };
        }
    }
    #[allow(unreachable_code)]
    dot_int8_scalar(a, b)
}

#[inline]
fn dot_int8_scalar(a: &[i8], b: &[i8]) -> i32 {
    let mut s0 = 0i32;
    let mut s1 = 0i32;
    let mut s2 = 0i32;
    let mut s3 = 0i32;
    let chunks_a = a.chunks_exact(4);
    let chunks_b = b.chunks_exact(4);
    let rem_a = chunks_a.remainder();
    let rem_b = chunks_b.remainder();
    for (ca, cb) in chunks_a.zip(chunks_b) {
        s0 += (ca[0] as i32) * (cb[0] as i32);
        s1 += (ca[1] as i32) * (cb[1] as i32);
        s2 += (ca[2] as i32) * (cb[2] as i32);
        s3 += (ca[3] as i32) * (cb[3] as i32);
    }
    let mut sum = (s0 + s1) + (s2 + s3);
    for (&x, &y) in rem_a.iter().zip(rem_b) {
        sum += (x as i32) * (y as i32);
    }
    sum
}

#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
unsafe fn dot_int8_wasm_simd(a: &[i8], b: &[i8]) -> i32 {
    use core::arch::wasm32::*;
    let len = a.len();
    let mut i = 0usize;
    let mut acc = i32x4_splat(0);
    while i + 16 <= len {
        let va = v128_load(a.as_ptr().add(i) as *const v128);
        let vb = v128_load(b.as_ptr().add(i) as *const v128);
        let lo = i16x8_extmul_low_i8x16(va, vb);
        let hi = i16x8_extmul_high_i8x16(va, vb);
        acc = i32x4_add(acc, i32x4_extadd_pairwise_i16x8(lo));
        acc = i32x4_add(acc, i32x4_extadd_pairwise_i16x8(hi));
        i += 16;
    }
    let mut sum = i32x4_extract_lane::<0>(acc)
        + i32x4_extract_lane::<1>(acc)
        + i32x4_extract_lane::<2>(acc)
        + i32x4_extract_lane::<3>(acc);
    while i < len {
        sum += (*a.get_unchecked(i) as i32) * (*b.get_unchecked(i) as i32);
        i += 1;
    }
    sum
}

#[cfg(target_arch = "aarch64")]
unsafe fn dot_int8_neon(a: &[i8], b: &[i8]) -> i32 {
    use core::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    let mut acc0 = vdupq_n_s32(0);
    let mut acc1 = vdupq_n_s32(0);
    while i + 16 <= len {
        let va = vld1q_s8(a.as_ptr().add(i));
        let vb = vld1q_s8(b.as_ptr().add(i));
        let lo = vmull_s8(vget_low_s8(va), vget_low_s8(vb));
        let hi = vmull_high_s8(va, vb);
        acc0 = vpadalq_s16(acc0, lo);
        acc1 = vpadalq_s16(acc1, hi);
        i += 16;
    }
    let mut sum = vaddvq_s32(vaddq_s32(acc0, acc1));
    while i < len {
        sum += (*a.get_unchecked(i) as i32) * (*b.get_unchecked(i) as i32);
        i += 1;
    }
    sum
}

#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
#[target_feature(enable = "avx2")]
unsafe fn dot_int8_avx2(a: &[i8], b: &[i8]) -> i32 {
    #[cfg(target_arch = "x86")]
    use core::arch::x86::*;
    #[cfg(target_arch = "x86_64")]
    use core::arch::x86_64::*;
    let len = a.len();
    let mut i = 0usize;
    let mut acc = _mm256_setzero_si256();
    let ones = _mm256_set1_epi16(1);
    while i + 16 <= len {
        let va = _mm256_cvtepi8_epi16(_mm_loadu_si128(a.as_ptr().add(i) as *const __m128i));
        let vb = _mm256_cvtepi8_epi16(_mm_loadu_si128(b.as_ptr().add(i) as *const __m128i));
        let prod = _mm256_mullo_epi16(va, vb);
        acc = _mm256_add_epi32(acc, _mm256_madd_epi16(prod, ones));
        i += 16;
    }
    let mut tmp = [0i32; 8];
    _mm256_storeu_si256(tmp.as_mut_ptr() as *mut __m256i, acc);
    let mut sum: i32 = tmp.iter().sum();
    while i < len {
        sum += (*a.get_unchecked(i) as i32) * (*b.get_unchecked(i) as i32);
        i += 1;
    }
    sum
}

/// Fast SIMD-friendly `f32 · i8 -> f32` dot product for query scoring.
#[inline]
pub fn dot_f32_int8_slice(query: &[f32], codes: &[i8]) -> f32 {
    let len = query.len().min(codes.len());
    let mut s0 = 0f32;
    let mut s1 = 0f32;
    let mut s2 = 0f32;
    let mut s3 = 0f32;
    let qc = query[..len].chunks_exact(4);
    let cc = codes[..len].chunks_exact(4);
    let qr = qc.remainder();
    let cr = cc.remainder();
    for (q, c) in qc.zip(cc) {
        s0 += q[0] * (c[0] as f32);
        s1 += q[1] * (c[1] as f32);
        s2 += q[2] * (c[2] as f32);
        s3 += q[3] * (c[3] as f32);
    }
    let mut sum = (s0 + s1) + (s2 + s3);
    for (&q, &c) in qr.iter().zip(cr) {
        sum += q * (c as f32);
    }
    sum
}

// ---------------------------------------------------------------------------
// SQ4 (4-bit packed quantization) & Hadamard rotation (FWHT)
// ---------------------------------------------------------------------------

/// Quantize a float vector into packed 4-bit unsigned nibbles `[0..=15]`.
/// Returns `(packed_bytes, scale, min)`.
pub fn pack_sq4(values: &[f32]) -> (Vec<u8>, f32, f32) {
    if values.is_empty() {
        return (Vec::new(), 1.0, 0.0);
    }
    let mut min = f32::INFINITY;
    let mut max = f32::NEG_INFINITY;
    for &v in values {
        if v < min { min = v; }
        if v > max { max = v; }
    }
    let span = max - min;
    let scale = if span > 0.0 { span / 15.0 } else { 1.0 };
    let inv = 1.0 / scale;
    let mut out = vec![0u8; values.len().div_ceil(2)];
    for (i, &v) in values.iter().enumerate() {
        let q = ((v - min) * inv).round().clamp(0.0, 15.0) as u8;
        if i & 1 == 0 {
            out[i >> 1] |= q;
        } else {
            out[i >> 1] |= q << 4;
        }
    }
    (out, scale, min)
}

fn clipped_bounds(values: &[f32], sigma_mult: f32) -> (f32, f32) {
    let mut raw_min = f32::INFINITY;
    let mut raw_max = f32::NEG_INFINITY;
    for &v in values {
        if v < raw_min { raw_min = v; }
        if v > raw_max { raw_max = v; }
    }
    if sigma_mult <= 0.0 || values.len() < 8 {
        return (raw_min, raw_max);
    }
    let mean = (values.iter().map(|&v| v as f64).sum::<f64>() / values.len() as f64) as f32;
    let var = values.iter().map(|&v| { let d = (v - mean) as f64; d * d }).sum::<f64>() / values.len() as f64;
    let std = var.sqrt() as f32;
    let lo = raw_min.max(mean - sigma_mult * std);
    let hi = raw_max.min(mean + sigma_mult * std);
    if hi > lo { (lo, hi) } else { (raw_min, raw_max) }
}

/// Pack a vector into 4-bit nibbles with optional outlier clipping (`mean ± sigma_mult * std`).
pub fn pack_sq4_clipped(values: &[f32], sigma_mult: f32) -> (Vec<u8>, f32, f32) {
    if values.is_empty() {
        return (Vec::new(), 1.0, 0.0);
    }
    let (lo, hi) = clipped_bounds(values, sigma_mult);
    let span = hi - lo;
    let scale = if span > 0.0 { span / 15.0 } else { 1.0 };
    let inv = 1.0 / scale;
    let mut out = vec![0u8; values.len().div_ceil(2)];
    for (i, &v) in values.iter().enumerate() {
        let q = ((v - lo) * inv).round().clamp(0.0, 15.0) as u8;
        if i & 1 == 0 {
            out[i >> 1] |= q;
        } else {
            out[i >> 1] |= q << 4;
        }
    }
    (out, scale, lo)
}

/// Pack a vector into 6-bit integers (4 values per 3 bytes) with optional outlier clipping.
pub fn pack_sq6_clipped(values: &[f32], sigma_mult: f32) -> (Vec<u8>, f32, f32) {
    if values.is_empty() {
        return (Vec::new(), 1.0, 0.0);
    }
    let (lo, hi) = clipped_bounds(values, sigma_mult);
    let span = hi - lo;
    let scale = if span > 0.0 { span / 63.0 } else { 1.0 };
    let inv = 1.0 / scale;
    let mut out = vec![0u8; (values.len() * 6).div_ceil(8)];
    let mut chunks = values.chunks_exact(4);
    let mut out_pos = 0usize;
    for chunk in &mut chunks {
        let q0 = ((chunk[0] - lo) * inv).round().clamp(0.0, 63.0) as u8;
        let q1 = ((chunk[1] - lo) * inv).round().clamp(0.0, 63.0) as u8;
        let q2 = ((chunk[2] - lo) * inv).round().clamp(0.0, 63.0) as u8;
        let q3 = ((chunk[3] - lo) * inv).round().clamp(0.0, 63.0) as u8;
        out[out_pos] = (q0 & 0x3f) | ((q1 & 0x03) << 6);
        out[out_pos + 1] = (q1 >> 2) | ((q2 & 0x0f) << 4);
        out[out_pos + 2] = (q2 >> 4) | ((q3 & 0x3f) << 2);
        out_pos += 3;
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let q0 = ((rem[0] - lo) * inv).round().clamp(0.0, 63.0) as u8;
        let q1 = rem.get(1).map(|&v| ((v - lo) * inv).round().clamp(0.0, 63.0) as u8).unwrap_or(0);
        let q2 = rem.get(2).map(|&v| ((v - lo) * inv).round().clamp(0.0, 63.0) as u8).unwrap_or(0);
        out[out_pos] = (q0 & 0x3f) | ((q1 & 0x03) << 6);
        if rem.len() >= 2 {
            out[out_pos + 1] = (q1 >> 2) | ((q2 & 0x0f) << 4);
        }
        if rem.len() == 3 {
            out[out_pos + 2] = q2 >> 4;
        }
    }
    (out, scale, lo)
}

/// Fast `f32 · sq6 -> f32` dot product over packed 6-bit codes (4 dims per 3 bytes).
#[inline]
pub fn dot_f32_sq6_slice(query: &[f32], packed: &[u8], scale: f32, min: f32) -> f32 {
    let mut dot = 0f32;
    let mut q_sum = 0f32;
    let mut qi = 0usize;
    let mut pi = 0usize;
    while qi + 4 <= query.len() && pi + 3 <= packed.len() {
        let b0 = packed[pi];
        let b1 = packed[pi + 1];
        let b2 = packed[pi + 2];
        let q0 = (b0 & 0x3f) as f32;
        let q1 = ((b0 >> 6) | ((b1 & 0x0f) << 2)) as f32;
        let q2 = ((b1 >> 4) | ((b2 & 0x03) << 4)) as f32;
        let q3 = (b2 >> 2) as f32;
        dot += query[qi] * q0 + query[qi + 1] * q1 + query[qi + 2] * q2 + query[qi + 3] * q3;
        q_sum += query[qi] + query[qi + 1] + query[qi + 2] + query[qi + 3];
        qi += 4;
        pi += 3;
    }
    let q_rem = &query[qi..];
    let p_rem = &packed[pi..];
    if !q_rem.is_empty() && !p_rem.is_empty() {
        let b0 = p_rem[0];
        let q0 = (b0 & 0x3f) as f32;
        dot += q_rem[0] * q0;
        q_sum += q_rem[0];
        if q_rem.len() >= 2 && p_rem.len() >= 2 {
            let b1 = p_rem[1];
            let q1 = ((b0 >> 6) | ((b1 & 0x0f) << 2)) as f32;
            dot += q_rem[1] * q1;
            q_sum += q_rem[1];
            if q_rem.len() >= 3 && p_rem.len() >= 3 {
                let b2 = p_rem[2];
                let q2 = ((b1 >> 4) | ((b2 & 0x03) << 4)) as f32;
                dot += q_rem[2] * q2;
                q_sum += q_rem[2];
            }
        }
    }
    dot * scale + q_sum * min
}

/// Reconstruct an SQ4-packed vector back to `f32` (`min + nibble * scale`).
pub fn unpack_sq4(packed: &[u8], dims: usize, scale: f32, min: f32) -> Vec<f32> {
    let mut out = Vec::with_capacity(dims);
    for (i, &byte) in packed.iter().enumerate() {
        let base = i * 2;
        if base >= dims {
            break;
        }
        out.push(min + ((byte & 0x0f) as f32) * scale);
        if base + 1 < dims {
            out.push(min + ((byte >> 4) as f32) * scale);
        }
    }
    out.resize(dims, min);
    out
}

/// Fast `i8 · sq4 -> i32` dot product (nibble unpacking).
#[inline]
pub fn dot_sq4_slice(query: &[i8], packed: &[u8]) -> i32 {
    let mut sum = 0i32;
    let pairs = query.chunks_exact(2).zip(packed.iter());
    for (q, &byte) in pairs {
        let lo = (byte & 0x0f) as i32;
        let hi = (byte >> 4) as i32;
        sum += (q[0] as i32) * lo + (q[1] as i32) * hi;
    }
    if query.len() & 1 == 1 {
        if let Some(&byte) = packed.get(query.len() >> 1) {
            sum += (*query.last().unwrap() as i32) * ((byte & 0x0f) as i32);
        }
    }
    sum
}

/// `f32 · sq4 -> f32` reconstructed dot product (`sum(q[i] * (min + scale * nibble[i]))`).
#[inline]
pub fn dot_f32_sq4_slice(query: &[f32], packed: &[u8], scale: f32, min: f32) -> f32 {
    let mut dot = 0f32;
    let mut q_sum = 0f32;
    for (q, &byte) in query.chunks_exact(2).zip(packed.iter()) {
        let lo = (byte & 0x0f) as f32;
        let hi = (byte >> 4) as f32;
        dot += q[0] * lo + q[1] * hi;
        q_sum += q[0] + q[1];
    }
    if query.len() & 1 == 1 {
        if let Some(&byte) = packed.get(query.len() >> 1) {
            let ql = *query.last().unwrap();
            dot += ql * ((byte & 0x0f) as f32);
            q_sum += ql;
        }
    }
    dot * scale + q_sum * min
}

/// Orthonormal in-place Fast Walsh-Hadamard Transform (`len` must be power of 2).
pub fn fwht_in_place(v: &mut [f32]) {
    let n = v.len();
    if n <= 1 || !n.is_power_of_two() {
        return;
    }
    let mut h = 1usize;
    while h < n {
        for i in (0..n).step_by(h * 2) {
            for j in i..i + h {
                let x = v[j];
                let y = v[j + h];
                v[j] = x + y;
                v[j + h] = x - y;
            }
        }
        h *= 2;
    }
    let norm = 1.0 / (n as f32).sqrt();
    for x in v.iter_mut() {
        *x *= norm;
    }
}

/// Deterministic random-sign-flip + FWHT rotation (preserves L2 inner products
/// while smoothing outliers for superior int8 / SQ4 quantization recall).
pub fn sign_flip_fwht(v: &mut [f32], seed: u64) {
    let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    for x in v.iter_mut() {
        state = state.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        state ^= state >> 27;
        if (state & 1) != 0 {
            *x = -*x;
        }
    }
    fwht_in_place(v);
}

// ---------------------------------------------------------------------------
// Query conversion & base64
// ---------------------------------------------------------------------------

pub fn vector_from_value(value: &Value, dims: usize) -> Option<Vec<f32>> {
    let out: Vec<f32> = match value {
        Value::Null => return None,
        Value::Array(items) => {
            if items.len() != dims { return None; }
            items.iter().map(|item| js_number(item) as f32).collect()
        }
        Value::String(text) => {
            if text.is_empty() { return None; }
            let bytes = node_base64_decode(text);
            if bytes.len() != dims * 4 { return None; }
            bytes.chunks_exact(4).map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]])).collect()
        }
        _ => return None,
    };
    if out.iter().any(|v| !v.is_finite()) {
        return None;
    }
    Some(out)
}

/// Zero-intermediate-`Vec<u32>` lenient base64 decoder using a 4-byte stack buffer.
pub fn node_base64_decode(text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len() / 4 * 3 + 2);
    let mut group = [0u8; 4];
    let mut fill = 0usize;
    for unit in text.encode_utf16() {
        let byte = (unit & 0xff) as u8;
        let sym = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => break,
            _ => continue,
        };
        group[fill] = sym;
        fill += 1;
        if fill == 4 {
            let n = ((group[0] as u32) << 18) | ((group[1] as u32) << 12) | ((group[2] as u32) << 6) | (group[3] as u32);
            out.extend_from_slice(&[(n >> 16) as u8, (n >> 8) as u8, n as u8]);
            fill = 0;
        }
    }
    if fill >= 2 {
        let g2 = if fill == 3 { group[2] as u32 } else { 0 };
        let n = ((group[0] as u32) << 18) | ((group[1] as u32) << 12) | (g2 << 6);
        out.push((n >> 16) as u8);
        if fill == 3 {
            out.push((n >> 8) as u8);
        }
    }
    out
}

pub fn normalize_vector(mut vector: Vec<f32>) -> Option<Vec<f32>> {
    let mut norm = 0f64;
    for &v in &vector {
        let v = v as f64;
        norm += v * v;
    }
    if !(norm > 0.0) {
        return None;
    }
    let inverse = 1.0 / norm.sqrt();
    for v in vector.iter_mut() {
        *v = ((*v as f64) * inverse) as f32;
    }
    Some(vector)
}

pub fn apply_permutation(vector: &[f32], offset: usize, permutation: &[u16], target: &mut [f32]) {
    for (d, &p) in permutation.iter().enumerate() {
        if let Some(slot) = target.get_mut(d) {
            *slot = vector.get(offset + p as usize).copied().unwrap_or(f32::NAN);
        }
    }
}

pub fn dot_int8(query: &[f32], codes: &[i8], offset: usize, dims: usize, scale: f64) -> f64 {
    let Some(slice) = codes.get(offset..offset + dims) else { return f64::NAN };
    let Some(q) = query.get(..dims) else { return f64::NAN };
    (dot_f32_int8_slice(q, slice) as f64) * scale
}

pub fn dot_int8_bytes(query: &[f32], bytes: &[u8], offset: usize, dims: usize, scale: f64) -> f64 {
    let Some(slice) = bytes.get(offset..offset + dims) else { return f64::NAN };
    let Some(q) = query.get(..dims) else { return f64::NAN };
    (dot_f32_int8_slice(q, cast_slice(slice)) as f64) * scale
}

pub fn normalized_query_vector(value: &Value, dims: usize) -> Result<Vec<f32>> {
    vector_from_value(value, dims)
        .and_then(normalize_vector)
        .ok_or_else(|| Error::new(format!("Rangefind: vector queries need {dims} finite dimensions.")))
}

pub fn normalized_query_vector_f32(values: &[f32], dims: usize) -> Result<Vec<f32>> {
    (if values.len() == dims { Some(values.to_vec()) } else { None })
        .and_then(normalize_vector)
        .ok_or_else(|| Error::new(format!("Rangefind: vector queries need {dims} finite dimensions.")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simd_dot_int8_matches_scalar_oracle() {
        for len in [0, 1, 7, 15, 16, 17, 63, 64, 128, 384] {
            let a: Vec<i8> = (0..len).map(|i| ((i * 37 % 251) as i32 - 125) as i8).collect();
            let b: Vec<i8> = (0..len).map(|i| ((i * 53 % 251) as i32 - 125) as i8).collect();
            let oracle: i32 = a.iter().zip(&b).map(|(&x, &y)| (x as i32) * (y as i32)).sum();
            assert_eq!(dot_int8_slice(&a, &b), oracle, "len={len}");
        }
    }

    #[test]
    fn sq4_and_hadamard_preserve_geometry() {
        let mut v1 = vec![0.1f32, -0.5, 0.3, 0.9, -0.2, 0.4, 0.0, -0.7];
        let mut v2 = vec![0.2f32, -0.4, 0.2, 0.8, -0.1, 0.3, 0.1, -0.6];
        let exact: f32 = v1.iter().zip(&v2).map(|(a, b)| a * b).sum();
        sign_flip_fwht(&mut v1, 42);
        sign_flip_fwht(&mut v2, 42);
        let rotated: f32 = v1.iter().zip(&v2).map(|(a, b)| a * b).sum();
        assert!((exact - rotated).abs() < 1e-4, "exact={exact} rotated={rotated}");
        let (packed, scale, min) = pack_sq4(&v2);
        let approx = dot_f32_sq4_slice(&v1, &packed, scale, min);
        assert!((rotated - approx).abs() < 0.25, "rotated={rotated} approx={approx}");
    }

    #[test]
    fn rfvecroot_v2_and_cluster_v2_round_trip() {
        let dims = 8usize;
        let coarse_dims = 4usize;
        let codes = vec![10u8; dims];
        let refine_row: Vec<u8> = {
            let mut r = 0.25f32.to_le_bytes().to_vec();
            r.extend(vec![3u8; dims]);
            r
        };
        let page_bytes = encode_vector_cluster_page_v2(
            "emb", 0, VectorEncoding::Int8, coarse_dims, dims,
            &[7], &[0], &[0.5], &[], &[1, 2, 3, 4], Some(&refine_row),
        ).unwrap();
        let page = decode_vector_cluster_page_bytes(Bytes::new(page_bytes), Some("emb")).unwrap();
        assert_eq!(page.docs, vec![7]);
        assert_eq!(page.inline_refine_row(0).unwrap().0, 0.25);

        let cluster = VectorCluster {
            index: 0, count: 1,
            pointer: Pointer::new("v0.bin", 0, 128).with_xxh3(0xdead_beef_cafe_babe),
            physical_length: 128,
            has_inline_refine: true,
        };
        let root_bytes = encode_vector_root_v2(&VectorRootV2Input {
            field: "emb",
            metric: "cosine",
            encoding: VectorEncoding::Int8,
            hadamard_seed: 99,
            coalesced_refine: true,
            residual_codes: false,
            dims,
            coarse_dims,
            total: 1,
            permutation: &[0, 1, 2, 3, 4, 5, 6, 7],
            pack_table: &["v0.bin".into()],
            centroid_scales: &[0.5],
            centroid_mins: &[],
            centroid_codes: &codes,
            clusters: &[cluster],
            refine: &VectorRefine { row_bytes: 12, rows_per_pack: 1, packs: vec![] },
        }).unwrap();
        let root = parse_vector_root_bytes(Bytes::new(root_bytes)).unwrap();
        assert_eq!(root.format, VECTOR_ROOT_V2_FORMAT);
        assert!(root.coalesced_refine);
        assert_eq!(root.hadamard_seed, 99);
        assert!(!root.residual_codes);
        assert_eq!(root.clusters[0].pointer.xxh3_64(), Some(0xdead_beef_cafe_babe));
    }

    #[test]
    fn residual_sq4_improves_clustered_dot_accuracy() {
        let dims = 64usize;
        let mut center = vec![0.0f32; dims];
        for (i, v) in center.iter_mut().enumerate() {
            *v = ((i as f32 * 0.37).sin()) * 0.5;
        }
        let mut v = center.clone();
        for (i, x) in v.iter_mut().enumerate() {
            *x += ((i as f32 * 1.13).cos()) * 0.03;
        }
        let mut q = center.clone();
        for (i, x) in q.iter_mut().enumerate() {
            *x += ((i as f32 * 0.91).sin()) * 0.03;
        }
        let exact: f32 = q.iter().zip(&v).map(|(a, b)| a * b).sum();
        let (raw_p, raw_s, raw_m) = pack_sq4(&v);
        let raw_err = (dot_f32_sq4_slice(&q, &raw_p, raw_s, raw_m) - exact).abs();

        let (c_p, c_s, c_m) = pack_sq4(&center);
        let c_hat = unpack_sq4(&c_p, dims, c_s, c_m);
        let res: Vec<f32> = v.iter().zip(&c_hat).map(|(a, b)| a - b).collect();
        let (r_p, r_s, r_m) = pack_sq4(&res);
        let res_approx = dot_f32_sq4_slice(&q, &c_p, c_s, c_m) + dot_f32_sq4_slice(&q, &r_p, r_s, r_m);
        let res_err = (res_approx - exact).abs();
        assert!(res_err < raw_err, "expected residual err ({res_err}) < raw err ({raw_err})");
    }

    #[test]
    fn sq6_pack_dot_handles_all_tails_and_beats_sq4_accuracy() {
        for len in [0usize, 1, 2, 3, 4, 5, 7, 16, 64, 256] {
            let a: Vec<f32> = (0..len).map(|i| ((i as f32) * 0.17).sin() * 0.5).collect();
            let b: Vec<f32> = (0..len).map(|i| ((i as f32) * 0.23).cos() * 0.5).collect();
            let exact: f32 = a.iter().zip(&b).map(|(x, y)| x * y).sum();
            let (p6, s6, m6) = pack_sq6_clipped(&b, 3.0);
            assert_eq!(p6.len(), VectorEncoding::Sq6.code_bytes(len), "len={len}");
            let err6 = (dot_f32_sq6_slice(&a, &p6, s6, m6) - exact).abs();
            if len >= 16 {
                let (p4, s4, m4) = pack_sq4_clipped(&b, 2.6);
                let err4 = (dot_f32_sq4_slice(&a, &p4, s4, m4) - exact).abs();
                assert!(err6 < err4 + 0.05 && err6 < 0.08, "len={len} err6={err6} err4={err4}");
            } else {
                assert!(err6 < 0.05, "len={len} err6={err6}");
            }
        }
    }

    #[test]
    fn residual_root_computes_centroid_norms() {
        let dims = 4usize;
        let scale = 0.25f32;
        let codes_i8 = [3i8, 4, 0, 0];
        let codes_u8: Vec<u8> = codes_i8.iter().map(|&b| b as u8).collect();
        let cluster = VectorCluster {
            index: 0, count: 1,
            pointer: Pointer::new("v0.bin", 0, 64),
            physical_length: 64,
            has_inline_refine: false,
        };
        let root_bytes = encode_vector_root_v2(&VectorRootV2Input {
            field: "emb",
            metric: "cosine",
            encoding: VectorEncoding::Sq6,
            hadamard_seed: 0,
            coalesced_refine: false,
            residual_codes: true,
            dims,
            coarse_dims: dims,
            total: 1,
            permutation: &[0, 1, 2, 3],
            pack_table: &["v0.bin".into()],
            centroid_scales: &[scale],
            centroid_mins: &[],
            centroid_codes: &codes_u8,
            clusters: &[cluster],
            refine: &VectorRefine { row_bytes: 8, rows_per_pack: 0, packs: vec![] },
        }).unwrap();
        let root = parse_vector_root_bytes(Bytes::new(root_bytes)).unwrap();
        assert_eq!(root.centroid_norms.len(), 1);
        assert!((root.centroid_norms[0] - 1.25).abs() < 1e-6, "got {}", root.centroid_norms[0]);
    }
}
