//! HTTP Range-packed STR R-tree polygon/line codec (encoder + decoder) and
//! exact geometry matching `CarnetForet/shared/contracts/TERRITOIRES.md`.
//!
//! Single Rust source of truth shared by `rust/builder` (`rangefind-build`)
//! and `rust/rangefind` (`PolygonLane`).

use std::borrow::Cow;
use std::collections::HashMap;
use std::rc::Rc;

use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::pointer::{Checksum, Pointer};
use crate::util::bytes::{assert_magic, Reader};

use super::read_utf8;

pub const GEO_POLY_ROOT_MAGIC: &[u8; 4] = b"RFPR";
pub const GEO_POLY_BRANCH_MAGIC: &[u8; 4] = b"RFPB";
pub const GEO_POLY_LEAF_MAGIC: &[u8; 4] = b"RFPL";

pub const GEO_POLY_INDEX_FORMAT: &str = "rfpolytree-v1";
pub const GEO_POLY_ROOT_FORMAT: &str = "rfpolytreeroot-v1";
pub const GEO_POLY_BRANCH_FORMAT: &str = "rfpolytreebranch-v1";
pub const GEO_POLY_LEAF_FORMAT: &str = "rfpolytreeleaf-v1";
pub const GEO_POLY_DEFAULT_SCALE: u64 = 100_000;
pub const GEO_POLY_SCALE_E7: u64 = 10_000_000;
pub const GEO_POLY_MAX_LAYERS: usize = 64;
pub const METERS_PER_DEGREE: f64 = 111_320.0;
pub const GEO_POLY_DEFAULT_MARGIN_METERS: f64 = 50.0;
pub const GEO_POLY_DEFAULT_LOD_VERTEX_THRESHOLD: usize = 64;
pub const GEO_POLY_DEFAULT_LOD_TOLERANCE_DEGREES: f64 = 0.002;

const FORMAT_VERSION: u64 = 1;
const NODE_KIND_LEAF: u8 = 0;
const NODE_KIND_BRANCH: u8 = 1;
const FEATURE_FLAG_POLYGONS: u8 = 0x01;
const FEATURE_FLAG_LINES: u8 = 0x02;
const GEOM_FLAG_HAS_LOD: u8 = 0x01;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolygonChildKind {
    Leaf,
    Branch,
}

#[derive(Clone, Debug)]
pub struct PolygonChildEntry {
    pub index: usize,
    pub bbox: [i32; 4],
    pub layer_mask_lo: u32,
    pub layer_mask_hi: u32,
    pub feature_count: u64,
    pub pointer: Pointer,
}

/// Encoder input for a child entry inside a root or branch page.
#[derive(Clone, Debug)]
pub struct PolygonChildSpec {
    pub bbox: [i32; 4],
    pub layer_mask_lo: u32,
    pub layer_mask_hi: u32,
    pub feature_count: u64,
    pub pack_index: usize,
    pub offset: u64,
    pub length: u64,
    pub logical_length: u64,
    pub checksum_algorithm: String,
    pub checksum_value: String,
}

#[derive(Clone, Debug)]
pub struct PolygonTreeRoot {
    pub version: u64,
    pub scale: u64,
    pub total_bbox: [i32; 4],
    pub feature_count: u64,
    pub leaf_size: u64,
    pub layers: Vec<String>,
    pub layer_index: HashMap<String, usize>,
    pub kinds: Vec<String>,
    pub kind_index: HashMap<String, usize>,
    pub pack_table: Vec<Rc<str>>,
    pub child_kind: PolygonChildKind,
    pub children: Vec<PolygonChildEntry>,
}

#[derive(Clone, Debug)]
pub struct PolygonBranchPage {
    pub version: u64,
    pub child_kind: PolygonChildKind,
    pub children: Vec<PolygonChildEntry>,
}

#[derive(Clone, Debug)]
pub struct PolygonGeomCoords {
    /// Flat quantized coordinates `[lon0, lat0, lon1, lat1, ...]`.
    pub coords: Vec<i32>,
    /// Optional precomputed simplified LOD coordinates (same flat layout).
    pub lod: Option<Vec<i32>>,
}

#[derive(Clone, Debug)]
pub struct PolygonFeature {
    pub id: String,
    pub layer_id: usize,
    pub kind_id: usize,
    pub name: String,
    pub meta: Value,
    pub bbox: [i32; 4],
    pub polygons: Option<Vec<Vec<PolygonGeomCoords>>>,
    pub lines: Option<Vec<PolygonGeomCoords>>,
}

#[derive(Clone, Debug)]
pub struct PolygonLeafPage {
    pub version: u64,
    pub features: Vec<PolygonFeature>,
}

// ---------------------------------------------------------------------------
// Bitmask helpers.

#[inline]
pub fn layer_mask_from_id(layer_id: usize) -> (u32, u32) {
    if layer_id < 32 {
        (1u32 << layer_id, 0)
    } else if layer_id < GEO_POLY_MAX_LAYERS {
        (0, 1u32 << (layer_id - 32))
    } else {
        (0, 0)
    }
}

#[inline]
pub fn layer_mask_overlaps(a_lo: u32, a_hi: u32, b_lo: u32, b_hi: u32) -> bool {
    (a_lo & b_lo) != 0 || (a_hi & b_hi) != 0
}

// ---------------------------------------------------------------------------
// Primitive writers (encoder).

#[inline]
fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let low = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

#[inline]
fn write_zigzag(out: &mut Vec<u8>, value: i64) {
    let encoded = ((value << 1) ^ (value >> 63)) as u64;
    write_varint(out, encoded);
}

#[inline]
fn write_utf8(out: &mut Vec<u8>, text: &str) {
    write_varint(out, text.len() as u64);
    out.extend_from_slice(text.as_bytes());
}

#[inline]
fn write_bbox(out: &mut Vec<u8>, bbox: [i32; 4]) {
    for coord in bbox {
        out.extend_from_slice(&coord.to_le_bytes());
    }
}

fn write_object_pointer(out: &mut Vec<u8>, child: &PolygonChildSpec) {
    write_varint(out, child.pack_index as u64);
    write_varint(out, child.offset);
    write_varint(out, child.length);
    write_varint(out, child.length);
    write_varint(out, child.logical_length);
    write_utf8(out, if child.checksum_value.is_empty() { "" } else { &child.checksum_algorithm });
    write_utf8(out, &child.checksum_value);
}

fn write_child_entry(out: &mut Vec<u8>, child: &PolygonChildSpec) {
    write_bbox(out, child.bbox);
    out.extend_from_slice(&child.layer_mask_lo.to_le_bytes());
    out.extend_from_slice(&child.layer_mask_hi.to_le_bytes());
    write_varint(out, child.feature_count);
    write_object_pointer(out, child);
}

fn write_flat_delta_coords(out: &mut Vec<u8>, flat: &[i32]) -> Result<()> {
    if flat.len() % 2 != 0 {
        return Err(Error::new("Rangefind geo polygon coordinate array must have even length."));
    }
    let count = flat.len() / 2;
    write_varint(out, count as u64);
    if count == 0 {
        return Ok(());
    }
    let mut prev_lon = flat[0] as i64;
    let mut prev_lat = flat[1] as i64;
    write_zigzag(out, prev_lon);
    write_zigzag(out, prev_lat);
    for i in 1..count {
        let lon = flat[i * 2] as i64;
        let lat = flat[i * 2 + 1] as i64;
        write_zigzag(out, lon - prev_lon);
        write_zigzag(out, lat - prev_lat);
        prev_lon = lon;
        prev_lat = lat;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Encoders.

pub fn encode_polygon_root(
    scale: u64,
    total_bbox: [i32; 4],
    feature_count: u64,
    leaf_size: u64,
    layers: &[String],
    kinds: &[String],
    pack_table: &[String],
    child_kind: PolygonChildKind,
    children: &[PolygonChildSpec],
) -> Result<Vec<u8>> {
    if scale == 0 {
        return Err(Error::new("Rangefind geo polygon root requires non-zero scale."));
    }
    if layers.len() > GEO_POLY_MAX_LAYERS {
        return Err(Error::new(format!(
            "Rangefind geo polygon index supports at most {GEO_POLY_MAX_LAYERS} layers, got {}.",
            layers.len()
        )));
    }
    let mut out = Vec::with_capacity(64 + children.len() * 96);
    out.extend_from_slice(GEO_POLY_ROOT_MAGIC);
    write_varint(&mut out, FORMAT_VERSION);
    write_varint(&mut out, scale);
    write_bbox(&mut out, total_bbox);
    write_varint(&mut out, feature_count);
    write_varint(&mut out, leaf_size);

    write_varint(&mut out, layers.len() as u64);
    for layer in layers {
        write_utf8(&mut out, layer);
    }

    write_varint(&mut out, kinds.len() as u64);
    for kind in kinds {
        write_utf8(&mut out, kind);
    }

    write_varint(&mut out, pack_table.len() as u64);
    for pack in pack_table {
        write_utf8(&mut out, pack);
    }

    out.push(match child_kind {
        PolygonChildKind::Leaf => NODE_KIND_LEAF,
        PolygonChildKind::Branch => NODE_KIND_BRANCH,
    });
    write_varint(&mut out, children.len() as u64);
    for child in children {
        if child.pack_index >= pack_table.len() {
            return Err(Error::new(format!(
                "Rangefind geo polygon child pack index {} out of bounds ({}).",
                child.pack_index,
                pack_table.len()
            )));
        }
        write_child_entry(&mut out, child);
    }
    Ok(out)
}

pub fn encode_polygon_branch(child_kind: PolygonChildKind, children: &[PolygonChildSpec]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + children.len() * 96);
    out.extend_from_slice(GEO_POLY_BRANCH_MAGIC);
    write_varint(&mut out, FORMAT_VERSION);
    out.push(match child_kind {
        PolygonChildKind::Leaf => NODE_KIND_LEAF,
        PolygonChildKind::Branch => NODE_KIND_BRANCH,
    });
    write_varint(&mut out, children.len() as u64);
    for child in children {
        write_child_entry(&mut out, child);
    }
    out
}

pub fn encode_polygon_leaf(features: &[PolygonFeature]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64 + features.len() * 128);
    out.extend_from_slice(GEO_POLY_LEAF_MAGIC);
    write_varint(&mut out, FORMAT_VERSION);
    write_varint(&mut out, features.len() as u64);
    for feature in features {
        write_utf8(&mut out, &feature.id);
        write_varint(&mut out, feature.layer_id as u64);
        write_varint(&mut out, feature.kind_id as u64);
        write_utf8(&mut out, &feature.name);
        let meta_is_empty = feature.meta.is_null()
            || feature.meta.as_object().is_some_and(|obj| obj.is_empty());
        if meta_is_empty {
            write_varint(&mut out, 0);
        } else {
            let meta_json = serde_json::to_string(&feature.meta)?;
            write_utf8(&mut out, &meta_json);
        }
        write_bbox(&mut out, feature.bbox);

        let has_polygons = feature.polygons.as_ref().is_some_and(|p| !p.is_empty());
        let has_lines = feature.lines.as_ref().is_some_and(|l| !l.is_empty());
        let mut flags = 0u8;
        if has_polygons {
            flags |= FEATURE_FLAG_POLYGONS;
        }
        if has_lines {
            flags |= FEATURE_FLAG_LINES;
        }
        out.push(flags);

        if has_polygons {
            let polys = feature.polygons.as_ref().unwrap();
            write_varint(&mut out, polys.len() as u64);
            for rings in polys {
                write_varint(&mut out, rings.len() as u64);
                for ring in rings {
                    let ring_flags = if ring.lod.is_some() { GEOM_FLAG_HAS_LOD } else { 0 };
                    out.push(ring_flags);
                    write_flat_delta_coords(&mut out, &ring.coords)?;
                    if let Some(lod) = &ring.lod {
                        write_flat_delta_coords(&mut out, lod)?;
                    }
                }
            }
        }
        if has_lines {
            let lines = feature.lines.as_ref().unwrap();
            write_varint(&mut out, lines.len() as u64);
            for line in lines {
                let line_flags = if line.lod.is_some() { GEOM_FLAG_HAS_LOD } else { 0 };
                out.push(line_flags);
                write_flat_delta_coords(&mut out, &line.coords)?;
                if let Some(lod) = &line.lod {
                    write_flat_delta_coords(&mut out, lod)?;
                }
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Primitive readers (decoder).

#[inline]
fn read_zigzag(reader: &mut Reader<'_>) -> i64 {
    let raw = reader.varint();
    if raw & 1 == 0 {
        (raw >> 1) as i64
    } else {
        -((raw >> 1) as i64) - 1
    }
}

#[inline]
fn read_bbox(reader: &mut Reader<'_>) -> [i32; 4] {
    [reader.i32_le(), reader.i32_le(), reader.i32_le(), reader.i32_le()]
}

fn read_object_pointer(reader: &mut Reader<'_>, pack_table: &[Rc<str>]) -> Result<Pointer> {
    let pack_index = reader.varint_usize();
    let pack = pack_table
        .get(pack_index)
        .cloned()
        .ok_or_else(|| Error::new(format!("Rangefind geo polygon pack index out of bounds: {pack_index}")))?;
    let offset = reader.varint();
    let length = reader.varint();
    let _physical_length = reader.varint();
    let logical_raw = reader.varint();
    let logical_length = if logical_raw > 0 { Some(logical_raw) } else { None };
    let algorithm = read_utf8(reader);
    let value = read_utf8(reader);
    let checksum = if value.is_empty() {
        None
    } else {
        Some(Checksum {
            algorithm: Rc::from(if algorithm.is_empty() { "sha256" } else { algorithm.as_str() }),
            value: Rc::from(value.as_str()),
        })
    };
    Ok(Pointer { pack, offset, length, logical_length, checksum, checksum_row: None })
}

fn read_child_entry(reader: &mut Reader<'_>, pack_table: &[Rc<str>], index: usize) -> Result<PolygonChildEntry> {
    let bbox = read_bbox(reader);
    let layer_mask_lo = reader.u32_le();
    let layer_mask_hi = reader.u32_le();
    let feature_count = reader.varint();
    let pointer = read_object_pointer(reader, pack_table)?;
    Ok(PolygonChildEntry { index, bbox, layer_mask_lo, layer_mask_hi, feature_count, pointer })
}

fn read_flat_delta_coords(reader: &mut Reader<'_>) -> Vec<i32> {
    let count = reader.varint_usize();
    if count == 0 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(count * 2);
    let mut lon = read_zigzag(reader);
    let mut lat = read_zigzag(reader);
    out.push(lon as i32);
    out.push(lat as i32);
    for _ in 1..count {
        lon += read_zigzag(reader);
        lat += read_zigzag(reader);
        out.push(lon as i32);
        out.push(lat as i32);
    }
    out
}

// ---------------------------------------------------------------------------
// Decoders.

pub fn decode_polygon_root(bytes: &[u8]) -> Result<PolygonTreeRoot> {
    assert_magic(bytes, GEO_POLY_ROOT_MAGIC, "Unsupported Rangefind geo polygon root")?;
    let mut reader = Reader::at(bytes, GEO_POLY_ROOT_MAGIC.len());
    let version = reader.varint();
    if version != FORMAT_VERSION {
        return Err(Error::new(format!("Unsupported Rangefind geo polygon root version {version}")));
    }
    let scale = reader.varint();
    if scale == 0 {
        return Err(Error::new("Rangefind geo polygon root has zero scale."));
    }
    let total_bbox = read_bbox(&mut reader);
    let feature_count = reader.varint();
    let leaf_size = reader.varint();

    let layer_count = reader.varint_usize();
    if layer_count > GEO_POLY_MAX_LAYERS {
        return Err(Error::new(format!("Rangefind geo polygon root has too many layers: {layer_count}")));
    }
    let mut layers = Vec::with_capacity(layer_count);
    let mut layer_index = HashMap::with_capacity(layer_count);
    for i in 0..layer_count {
        let name = read_utf8(&mut reader);
        layer_index.insert(name.clone(), i);
        layers.push(name);
    }

    let kind_count = reader.varint_usize();
    let mut kinds = Vec::with_capacity(kind_count);
    let mut kind_index = HashMap::with_capacity(kind_count);
    for i in 0..kind_count {
        let name = read_utf8(&mut reader);
        kind_index.insert(name.clone(), i);
        kinds.push(name);
    }

    let pack_count = reader.varint_usize();
    let mut pack_table = Vec::with_capacity(pack_count);
    for _ in 0..pack_count {
        pack_table.push(Rc::from(read_utf8(&mut reader)));
    }

    let child_kind = match reader.u8() {
        NODE_KIND_LEAF => PolygonChildKind::Leaf,
        NODE_KIND_BRANCH => PolygonChildKind::Branch,
        other => return Err(Error::new(format!("Unsupported Rangefind geo polygon root child kind {other}"))),
    };
    let child_count = reader.varint_usize();
    let mut children = Vec::with_capacity(child_count);
    for i in 0..child_count {
        children.push(read_child_entry(&mut reader, &pack_table, i)?);
    }
    if reader.pos != bytes.len() {
        return Err(Error::new("Rangefind geo polygon root has trailing bytes."));
    }
    Ok(PolygonTreeRoot {
        version,
        scale,
        total_bbox,
        feature_count,
        leaf_size,
        layers,
        layer_index,
        kinds,
        kind_index,
        pack_table,
        child_kind,
        children,
    })
}

pub fn decode_polygon_branch(bytes: &[u8], pack_table: &[Rc<str>]) -> Result<PolygonBranchPage> {
    assert_magic(bytes, GEO_POLY_BRANCH_MAGIC, "Unsupported Rangefind geo polygon branch page")?;
    let mut reader = Reader::at(bytes, GEO_POLY_BRANCH_MAGIC.len());
    let version = reader.varint();
    if version != FORMAT_VERSION {
        return Err(Error::new(format!("Unsupported Rangefind geo polygon branch page version {version}")));
    }
    let child_kind = match reader.u8() {
        NODE_KIND_LEAF => PolygonChildKind::Leaf,
        NODE_KIND_BRANCH => PolygonChildKind::Branch,
        other => return Err(Error::new(format!("Unsupported Rangefind geo polygon branch child kind {other}"))),
    };
    let child_count = reader.varint_usize();
    let mut children = Vec::with_capacity(child_count);
    for i in 0..child_count {
        children.push(read_child_entry(&mut reader, pack_table, i)?);
    }
    if reader.pos != bytes.len() {
        return Err(Error::new("Rangefind geo polygon branch page has trailing bytes."));
    }
    Ok(PolygonBranchPage { version, child_kind, children })
}

pub fn decode_polygon_leaf(bytes: &[u8]) -> Result<PolygonLeafPage> {
    assert_magic(bytes, GEO_POLY_LEAF_MAGIC, "Unsupported Rangefind geo polygon leaf page")?;
    let mut reader = Reader::at(bytes, GEO_POLY_LEAF_MAGIC.len());
    let version = reader.varint();
    if version != FORMAT_VERSION {
        return Err(Error::new(format!("Unsupported Rangefind geo polygon leaf page version {version}")));
    }
    let feature_count = reader.varint_usize();
    let mut features = Vec::with_capacity(feature_count);
    for _ in 0..feature_count {
        let id = read_utf8(&mut reader);
        let layer_id = reader.varint_usize();
        let kind_id = reader.varint_usize();
        let name = read_utf8(&mut reader);
        let meta_json = read_utf8(&mut reader);
        let meta = if meta_json.is_empty() {
            json!({})
        } else {
            serde_json::from_str(&meta_json).map_err(|err| Error::new(format!("Invalid geo polygon feature meta JSON: {err}")))?
        };
        let bbox = read_bbox(&mut reader);
        let flags = reader.u8();
        let polygons = if flags & FEATURE_FLAG_POLYGONS != 0 {
            let poly_count = reader.varint_usize();
            let mut polys = Vec::with_capacity(poly_count);
            for _ in 0..poly_count {
                let ring_count = reader.varint_usize();
                let mut rings = Vec::with_capacity(ring_count);
                for _ in 0..ring_count {
                    let ring_flags = reader.u8();
                    let coords = read_flat_delta_coords(&mut reader);
                    let lod = if ring_flags & GEOM_FLAG_HAS_LOD != 0 { Some(read_flat_delta_coords(&mut reader)) } else { None };
                    rings.push(PolygonGeomCoords { coords, lod });
                }
                polys.push(rings);
            }
            Some(polys)
        } else {
            None
        };
        let lines = if flags & FEATURE_FLAG_LINES != 0 {
            let line_count = reader.varint_usize();
            let mut out_lines = Vec::with_capacity(line_count);
            for _ in 0..line_count {
                let line_flags = reader.u8();
                let coords = read_flat_delta_coords(&mut reader);
                let lod = if line_flags & GEOM_FLAG_HAS_LOD != 0 { Some(read_flat_delta_coords(&mut reader)) } else { None };
                out_lines.push(PolygonGeomCoords { coords, lod });
            }
            Some(out_lines)
        } else {
            None
        };
        features.push(PolygonFeature { id, layer_id, kind_id, name, meta, bbox, polygons, lines });
    }
    if reader.pos != bytes.len() {
        return Err(Error::new("Rangefind geo polygon leaf page has trailing bytes."));
    }
    Ok(PolygonLeafPage { version, features })
}

// ---------------------------------------------------------------------------
// Exact geometry algorithms (matching CarnetForet TERRITOIRES.md).

#[inline]
pub fn bbox_intersects_i32(a: [i32; 4], b: [i32; 4]) -> bool {
    a[2] >= b[0] && a[0] <= b[2] && a[3] >= b[1] && a[1] <= b[3]
}

#[inline]
pub fn bbox_intersects_f64(a: [f64; 4], b: [f64; 4]) -> bool {
    a[2] >= b[0] && a[0] <= b[2] && a[3] >= b[1] && a[1] <= b[3]
}

#[inline]
pub fn bbox_union_i32(a: [i32; 4], b: [i32; 4]) -> [i32; 4] {
    [a[0].min(b[0]), a[1].min(b[1]), a[2].max(b[2]), a[3].max(b[3])]
}

#[inline]
pub fn bbox_contains_point_with_margin(bbox_deg: [f64; 4], lon: f64, lat: f64, margin_meters: f64) -> bool {
    let margin_lat = margin_meters / METERS_PER_DEGREE;
    let margin_lon = margin_lat / (lat * std::f64::consts::PI / 180.0).cos().max(0.1);
    lon >= bbox_deg[0] - margin_lon
        && lon <= bbox_deg[2] + margin_lon
        && lat >= bbox_deg[1] - margin_lat
        && lat <= bbox_deg[3] + margin_lat
}

#[inline]
pub fn bbox_to_deg(bbox: [i32; 4], scale: u64) -> [f64; 4] {
    let inv = 1.0 / (scale as f64);
    [bbox[0] as f64 * inv, bbox[1] as f64 * inv, bbox[2] as f64 * inv, bbox[3] as f64 * inv]
}

pub fn point_in_ring_quantized(lon: f64, lat: f64, flat: &[i32], scale: u64) -> bool {
    let n = flat.len() / 2;
    if n < 3 {
        return false;
    }
    let inv_scale = 1.0 / (scale as f64);
    let mut result = false;
    let mut prev = n - 1;
    for i in 0..n {
        let ax = flat[i * 2] as f64 * inv_scale;
        let ay = flat[i * 2 + 1] as f64 * inv_scale;
        let bx = flat[prev * 2] as f64 * inv_scale;
        let by = flat[prev * 2 + 1] as f64 * inv_scale;
        if (ay > lat) != (by > lat) && lon < (bx - ax) * (lat - ay) / (by - ay) + ax {
            result = !result;
        }
        prev = i;
    }
    result
}

#[inline]
pub fn point_to_segment_meters(lon: f64, lat: f64, a_lon: f64, a_lat: f64, b_lon: f64, b_lat: f64, kx: f64) -> f64 {
    let ax = (a_lon - lon) * kx;
    let ay = (a_lat - lat) * METERS_PER_DEGREE;
    let bx = (b_lon - lon) * kx;
    let by = (b_lat - lat) * METERS_PER_DEGREE;
    let dx = bx - ax;
    let dy = by - ay;
    let len_sq = dx * dx + dy * dy;
    let t = if len_sq == 0.0 {
        0.0
    } else {
        (-(ax * dx + ay * dy) / len_sq).clamp(0.0, 1.0)
    };
    (ax + t * dx).hypot(ay + t * dy)
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PolygonMatch {
    pub state: &'static str, // "inside" | "near"
    pub distance_meters: f64,
}

pub fn classify_polygon_feature(feature: &PolygonFeature, lon: f64, lat: f64, scale: u64, margin_meters: f64) -> Option<PolygonMatch> {
    let polygons = feature.polygons.as_ref()?;
    if polygons.is_empty() {
        return None;
    }
    let inv_scale = 1.0 / (scale as f64);
    let kx = METERS_PER_DEGREE * (lat * std::f64::consts::PI / 180.0).cos();
    let mut contained = false;
    let mut min_distance = f64::INFINITY;
    for rings in polygons {
        if rings.is_empty() {
            continue;
        }
        if !contained && point_in_ring_quantized(lon, lat, &rings[0].coords, scale) {
            let mut in_hole = false;
            for hole in &rings[1..] {
                if point_in_ring_quantized(lon, lat, &hole.coords, scale) {
                    in_hole = true;
                    break;
                }
            }
            if !in_hole {
                contained = true;
            }
        }
        for ring in rings {
            let flat = &ring.coords;
            let n = flat.len() / 2;
            if n < 2 {
                continue;
            }
            for i in 0..n {
                let j = if i + 1 == n { 0 } else { i + 1 };
                let d = point_to_segment_meters(
                    lon,
                    lat,
                    flat[i * 2] as f64 * inv_scale,
                    flat[i * 2 + 1] as f64 * inv_scale,
                    flat[j * 2] as f64 * inv_scale,
                    flat[j * 2 + 1] as f64 * inv_scale,
                    kx,
                );
                if d < min_distance {
                    min_distance = d;
                }
            }
        }
    }
    if min_distance <= margin_meters {
        Some(PolygonMatch { state: "near", distance_meters: min_distance })
    } else if contained {
        Some(PolygonMatch { state: "inside", distance_meters: min_distance })
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Douglas-Peucker simplification (on quantized flat coordinates).

#[inline]
fn perpendicular_dist_sq(px: f64, py: f64, ax: f64, ay: f64, bx: f64, by: f64) -> f64 {
    let dx = bx - ax;
    let dy = by - ay;
    let len_sq = dx * dx + dy * dy;
    if len_sq == 0.0 {
        let ex = px - ax;
        let ey = py - ay;
        return ex * ex + ey * ey;
    }
    let t = (((px - ax) * dx + (py - ay) * dy) / len_sq).clamp(0.0, 1.0);
    let ex = px - (ax + t * dx);
    let ey = py - (ay + t * dy);
    ex * ex + ey * ey
}

pub fn douglas_peucker_flat(flat: &[i32], tol_quantized: f64) -> Vec<i32> {
    let n = flat.len() / 2;
    if n <= 2 || tol_quantized <= 0.0 {
        return flat.to_vec();
    }
    let tol_sq = tol_quantized * tol_quantized;
    let mut keep = vec![false; n];
    keep[0] = true;
    keep[n - 1] = true;
    let mut stack = vec![(0usize, n - 1)];
    while let Some((start, end)) = stack.pop() {
        if end - start <= 1 {
            continue;
        }
        let ax = flat[start * 2] as f64;
        let ay = flat[start * 2 + 1] as f64;
        let bx = flat[end * 2] as f64;
        let by = flat[end * 2 + 1] as f64;
        let mut max_dist_sq = -1.0f64;
        let mut index = None;
        for i in (start + 1)..end {
            let d = perpendicular_dist_sq(flat[i * 2] as f64, flat[i * 2 + 1] as f64, ax, ay, bx, by);
            if d > max_dist_sq {
                max_dist_sq = d;
                index = Some(i);
            }
        }
        if max_dist_sq > tol_sq {
            if let Some(idx) = index {
                keep[idx] = true;
                stack.push((start, idx));
                stack.push((idx, end));
            }
        }
    }
    let mut out = Vec::with_capacity(flat.len());
    for i in 0..n {
        if keep[i] {
            out.push(flat[i * 2]);
            out.push(flat[i * 2 + 1]);
        }
    }
    out
}

pub fn simplify_ring_flat(flat: &[i32], tol_quantized: f64) -> Vec<i32> {
    let n = flat.len() / 2;
    if n <= 3 || tol_quantized <= 0.0 {
        return flat.to_vec();
    }
    let mut closed = Vec::with_capacity((n + 1) * 2);
    closed.extend_from_slice(flat);
    closed.push(flat[0]);
    closed.push(flat[1]);
    let simplified = douglas_peucker_flat(&closed, tol_quantized);
    let m = simplified.len() / 2;
    if m <= 3 {
        return flat.to_vec();
    }
    simplified[..(m - 1) * 2].to_vec()
}

pub fn simplify_line_flat(flat: &[i32], tol_quantized: f64) -> Vec<i32> {
    let n = flat.len() / 2;
    if n <= 2 || tol_quantized <= 0.0 {
        return flat.to_vec();
    }
    let simplified = douglas_peucker_flat(flat, tol_quantized);
    if simplified.len() / 2 >= 2 {
        simplified
    } else {
        flat.to_vec()
    }
}

pub fn flat_to_deg_pairs_json(flat: &[i32], scale: u64) -> Value {
    let inv = 1.0 / (scale as f64);
    let n = flat.len() / 2;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(json!([flat[i * 2] as f64 * inv, flat[i * 2 + 1] as f64 * inv]));
    }
    Value::Array(out)
}

pub fn select_geom_coords<'a>(
    geom: &'a PolygonGeomCoords,
    is_ring: bool,
    scale: u64,
    tolerance_degrees: f64,
    lod_tolerance_degrees: f64,
) -> Cow<'a, [i32]> {
    if !(tolerance_degrees > 0.0) {
        return Cow::Borrowed(&geom.coords);
    }
    let tol_q = tolerance_degrees * scale as f64;
    let min_len = if is_ring { 6 } else { 4 };
    if let Some(lod) = geom.lod.as_deref().filter(|l| l.len() >= min_len) {
        if lod_tolerance_degrees > 0.0 && tolerance_degrees >= lod_tolerance_degrees {
            if tolerance_degrees == lod_tolerance_degrees {
                return Cow::Borrowed(lod);
            }
            return Cow::Owned(if is_ring {
                simplify_ring_flat(lod, tol_q)
            } else {
                simplify_line_flat(lod, tol_q)
            });
        }
    }
    Cow::Owned(if is_ring {
        simplify_ring_flat(&geom.coords, tol_q)
    } else {
        simplify_line_flat(&geom.coords, tol_q)
    })
}

pub fn feature_geometry_json(
    feature: &PolygonFeature,
    scale: u64,
    tolerance_degrees: f64,
    lod_tolerance_degrees: f64,
) -> (Value, Value) {
    let polygons = match &feature.polygons {
        Some(polys) => Value::Array(
            polys
                .iter()
                .map(|rings| {
                    Value::Array(
                        rings
                            .iter()
                            .map(|ring| {
                                let chosen = select_geom_coords(ring, true, scale, tolerance_degrees, lod_tolerance_degrees);
                                flat_to_deg_pairs_json(&chosen, scale)
                            })
                            .collect(),
                    )
                })
                .collect(),
        ),
        None => Value::Array(Vec::new()),
    };
    let lines = match &feature.lines {
        Some(lines) => Value::Array(
            lines
                .iter()
                .map(|line| {
                    let chosen = select_geom_coords(line, false, scale, tolerance_degrees, lod_tolerance_degrees);
                    flat_to_deg_pairs_json(&chosen, scale)
                })
                .collect(),
        ),
        None => Value::Array(Vec::new()),
    };
    (polygons, lines)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_root_branch_leaf_codec() {
        let feat = PolygonFeature {
            id: "zec:1".into(),
            layer_id: 0,
            kind_id: 0,
            name: "Zec Test".into(),
            meta: json!({"rights": "Chasse et pêche"}),
            bbox: [-7_010_000, 5_000_000, -7_000_000, 5_010_000],
            polygons: Some(vec![vec![
                PolygonGeomCoords {
                    coords: vec![-7_010_000, 5_000_000, -7_000_000, 5_000_000, -7_000_000, 5_010_000, -7_010_000, 5_010_000],
                    lod: Some(vec![-7_010_000, 5_000_000, -7_000_000, 5_000_000, -7_000_000, 5_010_000, -7_010_000, 5_010_000]),
                },
            ]]),
            lines: None,
        };
        let leaf_bytes = encode_polygon_leaf(&[feat]).unwrap();
        let leaf = decode_polygon_leaf(&leaf_bytes).unwrap();
        assert_eq!(leaf.features.len(), 1);
        assert_eq!(leaf.features[0].id, "zec:1");
        assert_eq!(leaf.features[0].meta["rights"], "Chasse et pêche");
        assert!(leaf.features[0].polygons.as_ref().unwrap()[0][0].lod.is_some());

        let child = PolygonChildSpec {
            bbox: [-7_010_000, 5_000_000, -7_000_000, 5_010_000],
            layer_mask_lo: 1,
            layer_mask_hi: 0,
            feature_count: 1,
            pack_index: 0,
            offset: 12,
            length: 48,
            logical_length: leaf_bytes.len() as u64,
            checksum_algorithm: "sha256".into(),
            checksum_value: "abcd".into(),
        };
        let branch_bytes = encode_polygon_branch(PolygonChildKind::Leaf, std::slice::from_ref(&child));
        let pack_table = vec![Rc::from("0000.test.bin.gz")];
        let branch = decode_polygon_branch(&branch_bytes, &pack_table).unwrap();
        assert_eq!(branch.child_kind, PolygonChildKind::Leaf);
        assert_eq!(branch.children.len(), 1);
        assert_eq!(branch.children[0].pointer.offset, 12);

        let root_bytes = encode_polygon_root(
            GEO_POLY_DEFAULT_SCALE,
            child.bbox,
            1,
            32,
            &["territoires".into()],
            &["zec".into()],
            &["0000.test.bin.gz".into()],
            PolygonChildKind::Leaf,
            &[child],
        )
        .unwrap();
        let root = decode_polygon_root(&root_bytes).unwrap();
        assert_eq!(root.scale, GEO_POLY_DEFAULT_SCALE);
        assert_eq!(root.layers, vec!["territoires"]);
        assert_eq!(root.kinds, vec!["zec"]);
        assert_eq!(root.children.len(), 1);
    }

    #[test]
    fn douglas_peucker_basics() {
        let line = vec![0, 0, 50, 1, 100, 0, 150, 100, 200, 0];
        let simp = douglas_peucker_flat(&line, 5.0);
        assert_eq!(simp, vec![0, 0, 100, 0, 150, 100, 200, 0]);

        let ring = vec![0, 0, 100, 0, 100, 1, 100, 100, 0, 100];
        let simp_ring = simplify_ring_flat(&ring, 5.0);
        assert_eq!(simp_ring, vec![0, 0, 100, 0, 100, 100, 0, 100]);
    }
}
