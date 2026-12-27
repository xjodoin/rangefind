//! Pure-Rust streaming STR (Sort-Tile-Recursive) R-tree builder for
//! `geoPolygons` (`rfpolytree-v1`).
//!
//! Improvements in Rangefind 2.0:
//! - Streaming `.gz`-capable GeoJSON and `carnet-territoires` ingestion
//!   (never loads the whole file into a `serde_json::Value` DOM).
//! - O(N log N) in-place `str_pack` (fixes O(N²) `Vec::split_off` churn).
//! - Drops duplicate closing ring vertex in `carnet-territoires`.
//! - Exact `i128` rounded division in `rescale_i64`.
//! - Rayon-parallel simplification (LOD) and leaf/branch encoding.
//! - Thread-local Zstd pack compression with SHA-256 checksums.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};
use flate2::read::MultiGzDecoder;
use rangefind::codec::object_store::sha256_hex;
use rangefind::geo::polygons::{
    bbox_union_i32, encode_polygon_branch, encode_polygon_leaf, encode_polygon_root,
    layer_mask_from_id, simplify_line_flat, simplify_ring_flat, PolygonChildKind,
    PolygonChildSpec, PolygonFeature, PolygonGeomCoords, GEO_POLY_DEFAULT_LOD_TOLERANCE_DEGREES,
    GEO_POLY_DEFAULT_LOD_VERTEX_THRESHOLD, GEO_POLY_DEFAULT_SCALE, GEO_POLY_INDEX_FORMAT,
    GEO_POLY_MAX_LAYERS,
};
use rangefind::util::bytes::hex;
use rayon::prelude::*;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::storage::{zstd_compress, Archive};

const IO_BUF_BYTES: usize = 256 * 1024;

/// Canonical presentation order from `CarnetForet/shared/contracts/TERRITOIRES.md`.
const CARNET_KIND_ORDER: &[&str] = &[
    "zec",
    "reserve-faunique",
    "pourvoirie-droits-exclusifs",
    "territoire-exclusif-chasse",
    "parc-national-quebec",
    "parc-national-canada",
    "parc-regional",
    "reserve-ecologique",
    "refuge-faunique",
    "reserve-nationale-faune",
    "refuge-oiseaux-migrateurs",
    "propriete-privee-petite",
    "propriete-privee-grande",
    "concession-miniere-privee",
    "lot-mixte",
    "terres-categorie-1",
    "reserve-indienne",
    "chemin-forestier-principal",
    "chemin-acces-ressources",
    "courbe-bathymetrique",
    "district-migrateurs",
];

#[derive(Clone, Debug)]
pub struct PolygonInput {
    pub layer: String,
    pub path: PathBuf,
}

#[derive(Clone, Debug)]
pub struct PolygonBuildOptions {
    pub leaf_size: usize,
    pub branch_size: usize,
    pub scale: u64,
    pub pack_bytes: usize,
    pub lod_vertex_threshold: usize,
    pub lod_tolerance_degrees: f64,
}

impl Default for PolygonBuildOptions {
    fn default() -> Self {
        Self {
            leaf_size: 32,
            branch_size: 32,
            scale: GEO_POLY_DEFAULT_SCALE,
            pack_bytes: 8 << 20,
            lod_vertex_threshold: GEO_POLY_DEFAULT_LOD_VERTEX_THRESHOLD,
            lod_tolerance_degrees: GEO_POLY_DEFAULT_LOD_TOLERANCE_DEGREES,
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PolygonInputConfig {
    pub layer: String,
    pub path: PathBuf,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct PolygonBuildConfig {
    pub inputs: Vec<PolygonInputConfig>,
    pub leaf_size: usize,
    pub branch_size: usize,
    pub scale: u64,
    pub lod_vertex_threshold: usize,
    pub lod_tolerance_degrees: f64,
}

impl Default for PolygonBuildConfig {
    fn default() -> Self {
        let d = PolygonBuildOptions::default();
        Self {
            inputs: Vec::new(),
            leaf_size: d.leaf_size,
            branch_size: d.branch_size,
            scale: d.scale,
            lod_vertex_threshold: d.lod_vertex_threshold,
            lod_tolerance_degrees: d.lod_tolerance_degrees,
        }
    }
}

struct RawFeature {
    id: String,
    layer_id: usize,
    kind: String,
    name: String,
    meta: Value,
    bbox: [i32; 4],
    polygons: Option<Vec<Vec<PolygonGeomCoords>>>,
    lines: Option<Vec<PolygonGeomCoords>>,
}

struct TreeNode {
    bbox: [i32; 4],
    layer_mask_lo: u32,
    layer_mask_hi: u32,
    feature_count: u64,
    spec: PolygonChildSpec,
}

// ---------------------------------------------------------------------------
// Geometry & exact scaling helpers.

#[inline]
fn quantize_coord(value: f64, scale: u64) -> Result<i32> {
    ensure!(value.is_finite(), "non-finite coordinate: {value}");
    let scaled = (value * scale as f64).round();
    ensure!(
        scaled >= i32::MIN as f64 && scaled <= i32::MAX as f64,
        "coordinate {value} overflows i32 at scale {scale}"
    );
    Ok(scaled as i32)
}

#[inline]
fn rescale_i64(value: i64, from_scale: u64, to_scale: u64) -> Result<i32> {
    let out: i128 = if from_scale == to_scale {
        value as i128
    } else {
        let num = (value as i128) * (to_scale as i128);
        let den = from_scale as i128;
        if num >= 0 {
            (num + den / 2) / den
        } else {
            (num - den / 2) / den
        }
    };
    i32::try_from(out)
        .with_context(|| format!("coordinate {value} overflows i32 when rescaled to {to_scale}"))
}

#[inline]
fn update_bbox(bbox: &mut Option<[i32; 4]>, flat: &[i32]) {
    for pair in flat.chunks_exact(2) {
        let pt = [pair[0], pair[1], pair[0], pair[1]];
        *bbox = Some(match *bbox {
            Some(existing) => bbox_union_i32(existing, pt),
            None => pt,
        });
    }
}

fn maybe_lod_ring(coords: &[i32], options: &PolygonBuildOptions) -> Option<Vec<i32>> {
    if options.lod_tolerance_degrees <= 0.0 || coords.len() / 2 <= options.lod_vertex_threshold {
        return None;
    }
    let tol_q = options.lod_tolerance_degrees * options.scale as f64;
    let lod = simplify_ring_flat(coords, tol_q);
    (lod.len() < coords.len()).then_some(lod)
}

fn maybe_lod_line(coords: &[i32], options: &PolygonBuildOptions) -> Option<Vec<i32>> {
    if options.lod_tolerance_degrees <= 0.0 || coords.len() / 2 <= options.lod_vertex_threshold {
        return None;
    }
    let tol_q = options.lod_tolerance_degrees * options.scale as f64;
    let lod = simplify_line_flat(coords, tol_q);
    (lod.len() < coords.len()).then_some(lod)
}

fn decode_carnet_delta_flat(
    items: &[i64],
    from_scale: u64,
    to_scale: u64,
    drop_closing: bool,
    min_points: usize,
) -> Result<Vec<i32>> {
    ensure!(
        items.len() >= 2 && items.len() % 2 == 0,
        "invalid coordinate array length {}",
        items.len()
    );
    let mut out = Vec::with_capacity(items.len());
    let mut lon = items[0];
    let mut lat = items[1];
    out.push(rescale_i64(lon, from_scale, to_scale)?);
    out.push(rescale_i64(lat, from_scale, to_scale)?);
    for pair in items[2..].chunks_exact(2) {
        lon += pair[0];
        lat += pair[1];
        out.push(rescale_i64(lon, from_scale, to_scale)?);
        out.push(rescale_i64(lat, from_scale, to_scale)?);
    }
    if drop_closing && out.len() >= 4 {
        let last = out.len() - 2;
        if out[0] == out[last] && out[1] == out[last + 1] {
            out.truncate(last);
        }
    }
    ensure!(
        out.len() / 2 >= min_points,
        "carnet geometry has {} points (need at least {min_points})",
        out.len() / 2
    );
    Ok(out)
}

fn geojson_positions_to_flat(
    arr: &[Vec<f64>],
    scale: u64,
    drop_closing: bool,
    min_points: usize,
) -> Result<Vec<i32>> {
    let mut flat = Vec::with_capacity(arr.len() * 2);
    for pair in arr {
        ensure!(pair.len() >= 2, "GeoJSON position needs at least [lon, lat]");
        flat.push(quantize_coord(pair[0], scale)?);
        flat.push(quantize_coord(pair[1], scale)?);
    }
    if drop_closing && flat.len() >= 4 {
        let last = flat.len() - 2;
        if flat[0] == flat[last] && flat[1] == flat[last + 1] {
            flat.truncate(last);
        }
    }
    ensure!(
        flat.len() / 2 >= min_points,
        "GeoJSON geometry has {} points (need at least {min_points})",
        flat.len() / 2
    );
    Ok(flat)
}

// ---------------------------------------------------------------------------
// Streaming serde deserializers (zero full-file `Value` DOM).

#[derive(Deserialize)]
struct CarnetTerritoryDto {
    id: String,
    kind: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    rights: String,
    #[serde(default)]
    polygons: Option<Vec<Vec<Vec<i64>>>>,
    #[serde(default)]
    lines: Option<Vec<Vec<i64>>>,
}

#[derive(Deserialize)]
struct GeoFeatureDto {
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    geometry: Option<GeoGeomDto>,
    #[serde(default)]
    properties: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
struct GeoGeomDto {
    #[serde(rename = "type")]
    geom_type: String,
    coordinates: GeoCoords,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum GeoCoords {
    Line(Vec<Vec<f64>>),
    PolygonOrMultiLine(Vec<Vec<Vec<f64>>>),
    MultiPolygon(Vec<Vec<Vec<Vec<f64>>>>),
}

struct StreamingPolygonDoc {
    purpose: Option<String>,
    version: Option<u64>,
    doc_type: Option<String>,
    coord_scale: Option<u64>,
    layer_meta: Map<String, Value>,
    raw_territories: Vec<CarnetTerritoryDto>,
    raw_geojson_features: Vec<GeoFeatureDto>,
}

struct PolygonDocVisitor;

impl<'de> Visitor<'de> for PolygonDocVisitor {
    type Value = StreamingPolygonDoc;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a carnet-territoires v1 or GeoJSON FeatureCollection object")
    }

    fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut out = StreamingPolygonDoc {
            purpose: None,
            version: None,
            doc_type: None,
            coord_scale: None,
            layer_meta: Map::new(),
            raw_territories: Vec::new(),
            raw_geojson_features: Vec::new(),
        };
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "purpose" => out.purpose = Some(map.next_value()?),
                "version" => out.version = Some(map.next_value()?),
                "type" => out.doc_type = Some(map.next_value()?),
                "coordinateScale" => out.coord_scale = map.next_value()?,
                "edition" | "preparedAt" | "source" | "license" | "attribution" | "notice" => {
                    let v: Value = map.next_value()?;
                    out.layer_meta.insert(key, v);
                }
                "territories" => {
                    struct SeqCollector<'a>(&'a mut Vec<CarnetTerritoryDto>);
                    impl<'de, 'a> Visitor<'de> for SeqCollector<'a> {
                        type Value = ();
                        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                            f.write_str("territories array")
                        }
                        fn visit_seq<S>(self, mut seq: S) -> std::result::Result<(), S::Error>
                        where
                            S: SeqAccess<'de>,
                        {
                            while let Some(item) = seq.next_element::<CarnetTerritoryDto>()? {
                                self.0.push(item);
                            }
                            Ok(())
                        }
                    }
                    struct Seed<'a>(&'a mut Vec<CarnetTerritoryDto>);
                    impl<'de, 'a> de::DeserializeSeed<'de> for Seed<'a> {
                        type Value = ();
                        fn deserialize<D: Deserializer<'de>>(
                            self,
                            d: D,
                        ) -> std::result::Result<(), D::Error> {
                            d.deserialize_seq(SeqCollector(self.0))
                        }
                    }
                    map.next_value_seed(Seed(&mut out.raw_territories))?;
                }
                "features" => {
                    struct FeatCollector<'a>(&'a mut Vec<GeoFeatureDto>);
                    impl<'de, 'a> Visitor<'de> for FeatCollector<'a> {
                        type Value = ();
                        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                            f.write_str("features array")
                        }
                        fn visit_seq<S>(self, mut seq: S) -> std::result::Result<(), S::Error>
                        where
                            S: SeqAccess<'de>,
                        {
                            while let Some(item) = seq.next_element::<GeoFeatureDto>()? {
                                self.0.push(item);
                            }
                            Ok(())
                        }
                    }
                    struct FeatSeed<'a>(&'a mut Vec<GeoFeatureDto>);
                    impl<'de, 'a> de::DeserializeSeed<'de> for FeatSeed<'a> {
                        type Value = ();
                        fn deserialize<D: Deserializer<'de>>(
                            self,
                            d: D,
                        ) -> std::result::Result<(), D::Error> {
                            d.deserialize_seq(FeatCollector(self.0))
                        }
                    }
                    map.next_value_seed(FeatSeed(&mut out.raw_geojson_features))?;
                }
                _ => {
                    let _: IgnoredAny = map.next_value()?;
                }
            }
        }
        Ok(out)
    }
}

fn ingest_file(
    input: &PolygonInput,
    layer_id: usize,
    options: &PolygonBuildOptions,
) -> Result<(Vec<RawFeature>, Value)> {
    let mut source = BufReader::with_capacity(
        IO_BUF_BYTES,
        File::open(&input.path).with_context(|| format!("reading {}", input.path.display()))?,
    );
    let reader: Box<dyn Read> = if source.fill_buf()?.starts_with(&[31, 139]) {
        Box::new(BufReader::with_capacity(
            IO_BUF_BYTES,
            MultiGzDecoder::new(source),
        ))
    } else {
        Box::new(source)
    };
    let mut de = serde_json::Deserializer::from_reader(reader);
    let doc = de
        .deserialize_map(PolygonDocVisitor)
        .with_context(|| format!("streaming JSON in {}", input.path.display()))?;

    if doc.purpose.as_deref() == Some("carnet-territoires") {
        ensure!(
            doc.version == Some(1),
            "unsupported carnet-territoires version"
        );
        let from_scale = doc
            .coord_scale
            .filter(|s| *s > 0)
            .unwrap_or(GEO_POLY_DEFAULT_SCALE);
        let features: Vec<RawFeature> = doc
            .raw_territories
            .into_par_iter()
            .map(|item| -> Result<RawFeature> {
                let id = item.id;
                let rights = item.rights.trim();
                let meta = if rights.is_empty() {
                    json!({})
                } else {
                    json!({ "rights": rights })
                };
                let mut bbox: Option<[i32; 4]> = None;
                let polygons = match item.polygons {
                    Some(polys_arr) => {
                        ensure!(!polys_arr.is_empty(), "territory {id} has empty polygons");
                        let mut polys = Vec::with_capacity(polys_arr.len());
                        for rings_arr in polys_arr {
                            ensure!(!rings_arr.is_empty(), "territory {id} has empty ring list");
                            let mut rings = Vec::with_capacity(rings_arr.len());
                            for (r_idx, ring_val) in rings_arr.iter().enumerate() {
                                // Drop duplicate closing vertex for polygon rings.
                                let coords = decode_carnet_delta_flat(
                                    ring_val,
                                    from_scale,
                                    options.scale,
                                    true,
                                    3,
                                )
                                .with_context(|| format!("territory {id} ring {r_idx}"))?;
                                if r_idx == 0 {
                                    update_bbox(&mut bbox, &coords);
                                }
                                let lod = if r_idx == 0 {
                                    maybe_lod_ring(&coords, options)
                                } else {
                                    None
                                };
                                rings.push(PolygonGeomCoords { coords, lod });
                            }
                            polys.push(rings);
                        }
                        Some(polys)
                    }
                    None => None,
                };
                let lines = match item.lines {
                    Some(lines_arr) => {
                        ensure!(!lines_arr.is_empty(), "territory {id} has empty lines");
                        let mut out_lines = Vec::with_capacity(lines_arr.len());
                        for (l_idx, line_val) in lines_arr.iter().enumerate() {
                            let coords = decode_carnet_delta_flat(
                                line_val,
                                from_scale,
                                options.scale,
                                false,
                                2,
                            )
                            .with_context(|| format!("territory {id} line {l_idx}"))?;
                            update_bbox(&mut bbox, &coords);
                            let lod = maybe_lod_line(&coords, options);
                            out_lines.push(PolygonGeomCoords { coords, lod });
                        }
                        Some(out_lines)
                    }
                    None => None,
                };
                ensure!(
                    polygons.is_some() ^ lines.is_some(),
                    "territory {id} must have either polygons or lines (not both or neither)"
                );
                let bbox = bbox.with_context(|| format!("territory {id} has empty geometry"))?;
                Ok(RawFeature {
                    id,
                    layer_id,
                    kind: item.kind,
                    name: item.name.trim().to_string(),
                    meta,
                    bbox,
                    polygons,
                    lines,
                })
            })
            .collect::<Result<_>>()?;
        Ok((features, Value::Object(doc.layer_meta)))
    } else if doc.doc_type.as_deref() == Some("FeatureCollection") {
        let layer = input.layer.as_str();
        let features: Vec<Option<RawFeature>> = doc
            .raw_geojson_features
            .into_par_iter()
            .enumerate()
            .map(|(idx, item)| -> Result<Option<RawFeature>> {
                let Some(geom) = item.geometry else {
                    return Ok(None);
                };
                let props = item.properties.unwrap_or_default();
                let id = item
                    .id
                    .as_ref()
                    .or_else(|| props.get("id"))
                    .and_then(|v| match v {
                        Value::String(s) if !s.is_empty() => Some(s.clone()),
                        Value::Number(n) => Some(n.to_string()),
                        _ => None,
                    })
                    .unwrap_or_else(|| format!("{layer}:{idx}"));
                let kind = props
                    .get("kind")
                    .or_else(|| props.get("type"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| geom.geom_type.to_lowercase());
                let name = props
                    .get("name")
                    .or_else(|| props.get("title"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();

                let mut bbox: Option<[i32; 4]> = None;
                let (polygons, lines) = match (geom.geom_type.as_str(), geom.coordinates) {
                    ("Polygon", GeoCoords::PolygonOrMultiLine(rings_arr)) => {
                        ensure!(!rings_arr.is_empty(), "GeoJSON Polygon has no rings");
                        let mut rings = Vec::with_capacity(rings_arr.len());
                        for (r_idx, ring) in rings_arr.iter().enumerate() {
                            let coords = geojson_positions_to_flat(ring, options.scale, true, 3)?;
                            if r_idx == 0 {
                                update_bbox(&mut bbox, &coords);
                            }
                            let lod = if r_idx == 0 {
                                maybe_lod_ring(&coords, options)
                            } else {
                                None
                            };
                            rings.push(PolygonGeomCoords { coords, lod });
                        }
                        (Some(vec![rings]), None)
                    }
                    ("MultiPolygon", GeoCoords::MultiPolygon(polys_arr)) => {
                        ensure!(!polys_arr.is_empty(), "MultiPolygon feature {id} is empty");
                        let mut polys = Vec::with_capacity(polys_arr.len());
                        for rings_arr in &polys_arr {
                            ensure!(!rings_arr.is_empty(), "GeoJSON Polygon has no rings");
                            let mut rings = Vec::with_capacity(rings_arr.len());
                            for (r_idx, ring) in rings_arr.iter().enumerate() {
                                let coords =
                                    geojson_positions_to_flat(ring, options.scale, true, 3)?;
                                if r_idx == 0 {
                                    update_bbox(&mut bbox, &coords);
                                }
                                let lod = if r_idx == 0 {
                                    maybe_lod_ring(&coords, options)
                                } else {
                                    None
                                };
                                rings.push(PolygonGeomCoords { coords, lod });
                            }
                            polys.push(rings);
                        }
                        (Some(polys), None)
                    }
                    ("LineString", GeoCoords::Line(line)) => {
                        let coords = geojson_positions_to_flat(&line, options.scale, false, 2)?;
                        update_bbox(&mut bbox, &coords);
                        let lod = maybe_lod_line(&coords, options);
                        (None, Some(vec![PolygonGeomCoords { coords, lod }]))
                    }
                    ("MultiLineString", GeoCoords::PolygonOrMultiLine(lines_arr)) => {
                        ensure!(!lines_arr.is_empty(), "MultiLineString feature {id} is empty");
                        let mut out_lines = Vec::with_capacity(lines_arr.len());
                        for line in &lines_arr {
                            let coords = geojson_positions_to_flat(line, options.scale, false, 2)?;
                            update_bbox(&mut bbox, &coords);
                            let lod = maybe_lod_line(&coords, options);
                            out_lines.push(PolygonGeomCoords { coords, lod });
                        }
                        (None, Some(out_lines))
                    }
                    (other, _) => {
                        bail!("unsupported GeoJSON geometry type \"{other}\" on feature {id}")
                    }
                };
                let bbox = bbox.with_context(|| format!("GeoJSON feature {id} has empty geometry"))?;
                Ok(Some(RawFeature {
                    id,
                    layer_id,
                    kind,
                    name,
                    meta: Value::Object(props),
                    bbox,
                    polygons,
                    lines,
                }))
            })
            .collect::<Result<_>>()?;
        Ok((features.into_iter().flatten().collect(), json!({})))
    } else {
        bail!(
            "unsupported polygon input format in {} (expected carnet-territoires v1 or GeoJSON FeatureCollection)",
            input.path.display()
        );
    }
}

// ---------------------------------------------------------------------------
// O(N log N) STR (Sort-Tile-Recursive) R-tree packing via in-place slices.

fn str_pack<T>(
    mut items: Vec<T>,
    page_size: usize,
    bbox_of: impl Fn(&T) -> [i32; 4],
) -> Vec<Vec<T>> {
    if items.is_empty() {
        return Vec::new();
    }
    if items.len() <= page_size {
        return vec![items];
    }
    let num_leaves = items.len().div_ceil(page_size);
    let slices_per_axis = (num_leaves as f64).sqrt().ceil().max(1.0) as usize;
    let slice_cap = slices_per_axis * page_size;
    items.sort_unstable_by_key(|item| {
        let b = bbox_of(item);
        (b[0] as i64) + (b[2] as i64)
    });
    for slice in items.chunks_mut(slice_cap) {
        slice.sort_unstable_by_key(|item| {
            let b = bbox_of(item);
            (b[1] as i64) + (b[3] as i64)
        });
    }
    let mut groups = Vec::with_capacity(num_leaves);
    let mut iter = items.into_iter();
    loop {
        let mut group = Vec::with_capacity(page_size);
        for _ in 0..page_size {
            match iter.next() {
                Some(item) => group.push(item),
                None => break,
            }
        }
        if group.is_empty() {
            break;
        }
        groups.push(group);
    }
    groups
}

fn canonical_kind_table(features: &[RawFeature]) -> (Vec<String>, HashMap<String, usize>) {
    let seen: HashSet<&str> = features.iter().map(|f| f.kind.as_str()).collect();
    let mut kinds = Vec::with_capacity(seen.len());
    let mut index = HashMap::with_capacity(seen.len());
    for &known in CARNET_KIND_ORDER {
        if seen.contains(known) {
            index.insert(known.to_string(), kinds.len());
            kinds.push(known.to_string());
        }
    }
    let mut extra: BTreeSet<&str> = BTreeSet::new();
    for &kind in &seen {
        if !index.contains_key(kind) {
            extra.insert(kind);
        }
    }
    for kind in extra {
        index.insert(kind.to_string(), kinds.len());
        kinds.push(kind.to_string());
    }
    (kinds, index)
}

/// Write polygon tree packs into `out/geo-polygons/packs/` and return the
/// `manifest["geoPolygons"]` metadata object.
pub(crate) fn write_polygon_tree(
    out: &Path,
    inputs: &[PolygonInput],
    options: &PolygonBuildOptions,
) -> Result<Value> {
    ensure!(!inputs.is_empty(), "at least one polygon input is required");
    ensure!(
        inputs.len() <= GEO_POLY_MAX_LAYERS,
        "at most {GEO_POLY_MAX_LAYERS} polygon layers are supported"
    );
    ensure!(options.leaf_size >= 1, "leaf_size must be >= 1");
    ensure!(options.branch_size >= 2, "branch_size must be >= 2");
    ensure!(options.scale >= 1, "scale must be >= 1");
    ensure!(
        options.pack_bytes > 0 && options.pack_bytes <= u32::MAX as usize,
        "invalid pack_bytes"
    );

    let mut layers = Vec::with_capacity(inputs.len());
    let mut layer_names_seen = HashSet::new();
    let mut layers_meta = Map::new();
    let mut raw_features = Vec::new();
    for (layer_id, input) in inputs.iter().enumerate() {
        ensure!(
            !input.layer.is_empty() && layer_names_seen.insert(input.layer.clone()),
            "missing or duplicate polygon layer name \"{}\"",
            input.layer
        );
        let (feats, meta) = ingest_file(input, layer_id, options)?;
        if meta.as_object().is_some_and(|m| !m.is_empty()) {
            layers_meta.insert(input.layer.clone(), meta);
        }
        layers.push(input.layer.clone());
        raw_features.extend(feats);
    }
    ensure!(
        !raw_features.is_empty(),
        "no polygon or line features found in inputs"
    );

    let total_features = raw_features.len() as u64;
    let (kinds, kind_index) = canonical_kind_table(&raw_features);
    let features: Vec<PolygonFeature> = raw_features
        .into_iter()
        .map(|raw| PolygonFeature {
            id: raw.id,
            layer_id: raw.layer_id,
            kind_id: *kind_index.get(&raw.kind).expect("kind registered"),
            name: raw.name,
            meta: raw.meta,
            bbox: raw.bbox,
            polygons: raw.polygons,
            lines: raw.lines,
        })
        .collect();

    let pack_dir = "geo-polygons/packs";
    let pack_path = out.join(pack_dir);
    let mut archive = Archive::new_zstd_sha256(pack_path.clone(), options.pack_bytes)?;

    // Build & compress leaf pages in parallel via Rayon.
    let leaf_groups = str_pack(features, options.leaf_size, |f| f.bbox);
    let leaf_count = leaf_groups.len();
    let encoded_leaves: Vec<([i32; 4], u32, u32, u64, Vec<u8>, usize)> = leaf_groups
        .into_par_iter()
        .map(|group| -> Result<_> {
            let mut bbox = [i32::MAX, i32::MAX, i32::MIN, i32::MIN];
            let mut mask_lo = 0u32;
            let mut mask_hi = 0u32;
            for f in &group {
                bbox = bbox_union_i32(bbox, f.bbox);
                let (lo, hi) = layer_mask_from_id(f.layer_id);
                mask_lo |= lo;
                mask_hi |= hi;
            }
            let feature_count = group.len() as u64;
            let encoded = encode_polygon_leaf(&group).map_err(|e| anyhow::anyhow!("{e}"))?;
            let raw_len = encoded.len();
            let comp = zstd_compress(&encoded)?;
            Ok((bbox, mask_lo, mask_hi, feature_count, comp, raw_len))
        })
        .collect::<Result<_>>()?;

    let mut current_nodes = Vec::with_capacity(leaf_count);
    let mut total_bbox = [i32::MAX, i32::MAX, i32::MIN, i32::MIN];
    let mut total_raw_bytes = 0u64;
    for (bbox, mask_lo, mask_hi, feature_count, comp, raw_len) in encoded_leaves {
        total_bbox = bbox_union_i32(total_bbox, bbox);
        total_raw_bytes += raw_len as u64;
        let member = archive.insert_compressed(comp, raw_len)?;
        current_nodes.push(TreeNode {
            bbox,
            layer_mask_lo: mask_lo,
            layer_mask_hi: mask_hi,
            feature_count,
            spec: PolygonChildSpec {
                bbox,
                layer_mask_lo: mask_lo,
                layer_mask_hi: mask_hi,
                feature_count,
                pack_index: member.file,
                offset: member.at as u64,
                length: member.length as u64,
                logical_length: member.raw as u64,
                checksum_algorithm: "sha256".into(),
                checksum_value: hex(&member.digest),
            },
        });
    }

    // Build internal branch levels bottom-up in parallel.
    let mut current_kind = PolygonChildKind::Leaf;
    let mut branch_count = 0usize;
    let mut depth = 1usize;
    while current_nodes.len() > options.branch_size {
        let groups = str_pack(current_nodes, options.branch_size, |n| n.bbox);
        let ck = current_kind;
        let encoded_branches: Vec<([i32; 4], u32, u32, u64, Vec<u8>, usize)> = groups
            .into_par_iter()
            .map(|group| -> Result<_> {
                let mut bbox = [i32::MAX, i32::MAX, i32::MIN, i32::MIN];
                let mut mask_lo = 0u32;
                let mut mask_hi = 0u32;
                let mut feature_count = 0u64;
                let mut specs = Vec::with_capacity(group.len());
                for node in group {
                    bbox = bbox_union_i32(bbox, node.bbox);
                    mask_lo |= node.layer_mask_lo;
                    mask_hi |= node.layer_mask_hi;
                    feature_count += node.feature_count;
                    specs.push(node.spec);
                }
                let encoded = encode_polygon_branch(ck, &specs);
                let raw_len = encoded.len();
                let comp = zstd_compress(&encoded)?;
                Ok((bbox, mask_lo, mask_hi, feature_count, comp, raw_len))
            })
            .collect::<Result<_>>()?;

        let mut next_nodes = Vec::with_capacity(encoded_branches.len());
        for (bbox, mask_lo, mask_hi, feature_count, comp, raw_len) in encoded_branches {
            total_raw_bytes += raw_len as u64;
            let member = archive.insert_compressed(comp, raw_len)?;
            branch_count += 1;
            next_nodes.push(TreeNode {
                bbox,
                layer_mask_lo: mask_lo,
                layer_mask_hi: mask_hi,
                feature_count,
                spec: PolygonChildSpec {
                    bbox,
                    layer_mask_lo: mask_lo,
                    layer_mask_hi: mask_hi,
                    feature_count,
                    pack_index: member.file,
                    offset: member.at as u64,
                    length: member.length as u64,
                    logical_length: member.raw as u64,
                    checksum_algorithm: "sha256".into(),
                    checksum_value: hex(&member.digest),
                },
            });
        }
        current_nodes = next_nodes;
        current_kind = PolygonChildKind::Branch;
        depth += 1;
    }

    let pack_table = archive.finish()?;
    let root_specs: Vec<PolygonChildSpec> = current_nodes.into_iter().map(|n| n.spec).collect();
    let root_raw = encode_polygon_root(
        options.scale,
        total_bbox,
        total_features,
        options.leaf_size as u64,
        &layers,
        &kinds,
        &pack_table,
        current_kind,
        &root_specs,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    total_raw_bytes += root_raw.len() as u64;
    let root_comp = zstd_compress(&root_raw)?;
    let root_digest: [u8; 32] = Sha256::digest(&root_comp).into();
    let root_hex = hex(&root_digest);
    let root_file = format!("root.{}.bin.zst", &root_hex[..24]);
    fs::write(pack_path.join(&root_file), &root_comp)?;

    let mut total_pack_bytes = root_comp.len() as u64;
    for name in &pack_table {
        total_pack_bytes += fs::metadata(pack_path.join(name))?.len();
    }

    let inv_scale = 1.0 / options.scale as f64;
    let total_bbox_deg = [
        total_bbox[0] as f64 * inv_scale,
        total_bbox[1] as f64 * inv_scale,
        total_bbox[2] as f64 * inv_scale,
        total_bbox[3] as f64 * inv_scale,
    ];
    debug_assert_eq!(sha256_hex(&root_comp), root_hex);

    Ok(json!({
        "format": GEO_POLY_INDEX_FORMAT,
        "version": 1,
        "storage": "range-pack-v1",
        "compression": "zstd",
        "pack_dir": pack_dir,
        "packs": pack_table.len() + 1,
        "pack_table": pack_table,
        "scale": options.scale,
        "feature_count": total_features,
        "leaf_size": options.leaf_size,
        "branch_size": options.branch_size,
        "leaf_count": leaf_count,
        "branch_count": branch_count,
        "depth": depth,
        "layers": layers,
        "kinds": kinds,
        "layers_meta": layers_meta,
        "total_bbox": total_bbox_deg,
        "lod_tolerance_degrees": options.lod_tolerance_degrees,
        "lod_vertex_threshold": options.lod_vertex_threshold,
        "raw_bytes": total_raw_bytes,
        "pack_bytes": total_pack_bytes,
        "root": {
            "pack": root_file,
            "offset": 0,
            "length": root_comp.len(),
            "logicalLength": root_raw.len(),
            "checksum": {
                "algorithm": "sha256",
                "value": root_hex
            }
        }
    }))
}

/// Standalone polygon-only static index builder.
pub fn build_polygons(
    inputs: &[PolygonInput],
    output: &Path,
    options: &PolygonBuildOptions,
) -> Result<Value> {
    let vacant = || -> Result<()> {
        if output.exists() {
            ensure!(
                output.is_dir() && fs::read_dir(output)?.next().is_none(),
                "output is not an empty directory: {}",
                output.display()
            );
        }
        Ok(())
    };
    vacant()?;
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let stage = tempfile::tempdir_in(parent)?;
    let out = stage.path();
    let geo_polygons = write_polygon_tree(out, inputs, options)?;
    let total = geo_polygons["feature_count"].clone();
    let manifest = json!({
        "version": 1,
        "engine": "rangefind",
        "kind": "polygons",
        "total": total,
        "features": { "geoPolygons": true },
        "geoPolygons": geo_polygons
    });
    let bytes = serde_json::to_vec(&manifest)?;
    fs::write(out.join("manifest.json"), &bytes)?;
    fs::write(out.join("manifest.min.json"), bytes)?;
    vacant()?;
    fs::rename(out, output)?;
    Ok(manifest)
}

/// Build `geoPolygons` sidecar inside an existing staging directory.
pub(crate) fn build_sidecar(
    out: &Path,
    cfg: &PolygonBuildConfig,
    pack_bytes: usize,
) -> Result<Value> {
    let inputs: Vec<PolygonInput> = cfg
        .inputs
        .iter()
        .map(|i| PolygonInput {
            layer: i.layer.clone(),
            path: i.path.clone(),
        })
        .collect();
    let opts = PolygonBuildOptions {
        leaf_size: cfg.leaf_size,
        branch_size: cfg.branch_size,
        scale: cfg.scale,
        pack_bytes,
        lod_vertex_threshold: cfg.lod_vertex_threshold,
        lod_tolerance_degrees: cfg.lod_tolerance_degrees,
    };
    write_polygon_tree(out, &inputs, &opts)
}
