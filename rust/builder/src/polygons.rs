//! Pure-Rust STR (Sort-Tile-Recursive) R-tree builder for `geoPolygons`
//! (`rfpolytree-v1`).
//!
//! Reuses `rangefind::geo::polygons` binary encoders (single source of truth)
//! and `storage::Archive` (content-addressed SHA-256 `.bin.gz` packs).
//!
//! Supported input formats:
//! - CarnetForet `carnet-territoires` v1 JSON
//! - Standard GeoJSON `FeatureCollection` (`Polygon`, `MultiPolygon`,
//!   `LineString`, `MultiLineString`)

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};
use rangefind::codec::object_store::sha256_hex;
use rangefind::geo::polygons::{
    bbox_union_i32, encode_polygon_branch, encode_polygon_leaf, encode_polygon_root,
    layer_mask_from_id, simplify_line_flat, simplify_ring_flat, PolygonChildKind,
    PolygonChildSpec, PolygonFeature, PolygonGeomCoords, GEO_POLY_DEFAULT_LOD_TOLERANCE_DEGREES,
    GEO_POLY_DEFAULT_LOD_VERTEX_THRESHOLD, GEO_POLY_DEFAULT_SCALE, GEO_POLY_INDEX_FORMAT,
    GEO_POLY_MAX_LAYERS,
};
use rangefind::util::bytes::hex;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::storage::{gzip, Archive};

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
// Geometry & ingestion helpers.

fn quantize_coord(value: f64, scale: u64) -> Result<i32> {
    ensure!(value.is_finite(), "non-finite coordinate: {value}");
    let scaled = (value * scale as f64).round();
    ensure!(
        scaled >= i32::MIN as f64 && scaled <= i32::MAX as f64,
        "coordinate {value} overflows i32 at scale {scale}"
    );
    Ok(scaled as i32)
}

fn rescale_i64(value: i64, from_scale: u64, to_scale: u64) -> Result<i32> {
    let out = if from_scale == to_scale {
        value
    } else {
        ((value as f64) * (to_scale as f64) / (from_scale as f64)).round() as i64
    };
    i32::try_from(out)
        .with_context(|| format!("coordinate {value} overflows i32 when rescaled to {to_scale}"))
}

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
    arr: &Value,
    from_scale: u64,
    to_scale: u64,
    min_points: usize,
) -> Result<Vec<i32>> {
    let items = arr.as_array().context("expected coordinate array")?;
    ensure!(
        items.len() % 2 == 0 && items.len() / 2 >= min_points,
        "invalid coordinate array length {}",
        items.len()
    );
    let mut out = Vec::with_capacity(items.len());
    let mut lon = items[0].as_i64().context("expected integer lon0")?;
    let mut lat = items[1].as_i64().context("expected integer lat0")?;
    out.push(rescale_i64(lon, from_scale, to_scale)?);
    out.push(rescale_i64(lat, from_scale, to_scale)?);
    for pair in items[2..].chunks_exact(2) {
        lon += pair[0].as_i64().context("expected integer dLon")?;
        lat += pair[1].as_i64().context("expected integer dLat")?;
        out.push(rescale_i64(lon, from_scale, to_scale)?);
        out.push(rescale_i64(lat, from_scale, to_scale)?);
    }
    Ok(out)
}

fn ingest_carnet_territoires(
    doc: &Value,
    layer_id: usize,
    options: &PolygonBuildOptions,
) -> Result<(Vec<RawFeature>, Value)> {
    ensure!(
        doc.get("version").and_then(Value::as_u64) == Some(1),
        "unsupported carnet-territoires version"
    );
    let from_scale = doc
        .get("coordinateScale")
        .and_then(Value::as_u64)
        .filter(|s| *s > 0)
        .unwrap_or(GEO_POLY_DEFAULT_SCALE);
    let territories = doc
        .get("territories")
        .and_then(Value::as_array)
        .context("carnet-territoires missing territories array")?;

    let mut features = Vec::with_capacity(territories.len());
    for (idx, item) in territories.iter().enumerate() {
        let id = item
            .get("id")
            .and_then(Value::as_str)
            .with_context(|| format!("territory #{idx} missing id"))?
            .to_string();
        let kind = item
            .get("kind")
            .and_then(Value::as_str)
            .with_context(|| format!("territory {id} missing kind"))?
            .to_string();
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let rights = item
            .get("rights")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let meta = if rights.is_empty() {
            json!({})
        } else {
            json!({ "rights": rights })
        };

        let mut bbox: Option<[i32; 4]> = None;
        let polygons = match item.get("polygons").filter(|v| !v.is_null()) {
            Some(polys_val) => {
                let polys_arr = polys_val
                    .as_array()
                    .with_context(|| format!("territory {id} polygons must be array"))?;
                ensure!(!polys_arr.is_empty(), "territory {id} has empty polygons");
                let mut polys = Vec::with_capacity(polys_arr.len());
                for poly_val in polys_arr {
                    let rings_arr = poly_val
                        .as_array()
                        .with_context(|| format!("territory {id} polygon must be array of rings"))?;
                    ensure!(!rings_arr.is_empty(), "territory {id} has empty ring list");
                    let mut rings = Vec::with_capacity(rings_arr.len());
                    for (r_idx, ring_val) in rings_arr.iter().enumerate() {
                        let coords = decode_carnet_delta_flat(ring_val, from_scale, options.scale, 3)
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

        let lines = match item.get("lines").filter(|v| !v.is_null()) {
            Some(lines_val) => {
                let lines_arr = lines_val
                    .as_array()
                    .with_context(|| format!("territory {id} lines must be array"))?;
                ensure!(!lines_arr.is_empty(), "territory {id} has empty lines");
                let mut out_lines = Vec::with_capacity(lines_arr.len());
                for (l_idx, line_val) in lines_arr.iter().enumerate() {
                    let coords = decode_carnet_delta_flat(line_val, from_scale, options.scale, 2)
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

        features.push(RawFeature {
            id,
            layer_id,
            kind,
            name,
            meta,
            bbox,
            polygons,
            lines,
        });
    }

    let mut layer_meta = Map::new();
    for key in ["edition", "preparedAt", "source", "license", "attribution", "notice"] {
        if let Some(val) = doc.get(key) {
            layer_meta.insert(key.into(), val.clone());
        }
    }
    Ok((features, Value::Object(layer_meta)))
}

fn geojson_coords_to_flat(
    coords: &Value,
    scale: u64,
    drop_closing: bool,
    min_points: usize,
) -> Result<Vec<i32>> {
    let arr = coords.as_array().context("GeoJSON coordinates must be array")?;
    let mut flat = Vec::with_capacity(arr.len() * 2);
    for pt in arr {
        let pair = pt.as_array().context("GeoJSON position must be array")?;
        ensure!(pair.len() >= 2, "GeoJSON position needs at least [lon, lat]");
        let lon = pair[0].as_f64().context("GeoJSON lon must be number")?;
        let lat = pair[1].as_f64().context("GeoJSON lat must be number")?;
        flat.push(quantize_coord(lon, scale)?);
        flat.push(quantize_coord(lat, scale)?);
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

fn geojson_polygon_rings(
    rings_val: &Value,
    scale: u64,
    options: &PolygonBuildOptions,
    bbox: &mut Option<[i32; 4]>,
) -> Result<Vec<PolygonGeomCoords>> {
    let rings_arr = rings_val.as_array().context("GeoJSON Polygon must be array of rings")?;
    ensure!(!rings_arr.is_empty(), "GeoJSON Polygon has no rings");
    let mut rings = Vec::with_capacity(rings_arr.len());
    for (r_idx, ring_val) in rings_arr.iter().enumerate() {
        let coords = geojson_coords_to_flat(ring_val, scale, true, 3)?;
        if r_idx == 0 {
            update_bbox(bbox, &coords);
        }
        let lod = if r_idx == 0 {
            maybe_lod_ring(&coords, options)
        } else {
            None
        };
        rings.push(PolygonGeomCoords { coords, lod });
    }
    Ok(rings)
}

fn ingest_geojson(
    doc: &Value,
    layer: &str,
    layer_id: usize,
    options: &PolygonBuildOptions,
) -> Result<(Vec<RawFeature>, Value)> {
    let items = doc
        .get("features")
        .and_then(Value::as_array)
        .context("GeoJSON FeatureCollection missing features array")?;
    let mut features = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        let geom = match item.get("geometry").filter(|v| v.is_object()) {
            Some(g) => g,
            None => continue,
        };
        let geom_type = geom.get("type").and_then(Value::as_str).unwrap_or("");
        let coords_val = geom
            .get("coordinates")
            .with_context(|| format!("GeoJSON feature #{idx} missing coordinates"))?;
        let props = item
            .get("properties")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let id = item
            .get("id")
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
            .unwrap_or_else(|| geom_type.to_lowercase());
        let name = props
            .get("name")
            .or_else(|| props.get("title"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        let mut bbox: Option<[i32; 4]> = None;
        let (polygons, lines) = match geom_type {
            "Polygon" => {
                let rings = geojson_polygon_rings(coords_val, options.scale, options, &mut bbox)?;
                (Some(vec![rings]), None)
            }
            "MultiPolygon" => {
                let arr = coords_val.as_array().context("MultiPolygon coordinates must be array")?;
                let mut polys = Vec::with_capacity(arr.len());
                for poly in arr {
                    polys.push(geojson_polygon_rings(poly, options.scale, options, &mut bbox)?);
                }
                ensure!(!polys.is_empty(), "MultiPolygon feature {id} is empty");
                (Some(polys), None)
            }
            "LineString" => {
                let coords = geojson_coords_to_flat(coords_val, options.scale, false, 2)?;
                update_bbox(&mut bbox, &coords);
                let lod = maybe_lod_line(&coords, options);
                (None, Some(vec![PolygonGeomCoords { coords, lod }]))
            }
            "MultiLineString" => {
                let arr = coords_val.as_array().context("MultiLineString coordinates must be array")?;
                let mut out_lines = Vec::with_capacity(arr.len());
                for line in arr {
                    let coords = geojson_coords_to_flat(line, options.scale, false, 2)?;
                    update_bbox(&mut bbox, &coords);
                    let lod = maybe_lod_line(&coords, options);
                    out_lines.push(PolygonGeomCoords { coords, lod });
                }
                ensure!(!out_lines.is_empty(), "MultiLineString feature {id} is empty");
                (None, Some(out_lines))
            }
            other => bail!("unsupported GeoJSON geometry type \"{other}\" on feature {id}"),
        };
        let bbox = bbox.with_context(|| format!("GeoJSON feature {id} has empty geometry"))?;
        features.push(RawFeature {
            id,
            layer_id,
            kind,
            name,
            meta: Value::Object(props),
            bbox,
            polygons,
            lines,
        });
    }
    Ok((features, json!({})))
}

fn ingest_file(
    input: &PolygonInput,
    layer_id: usize,
    options: &PolygonBuildOptions,
) -> Result<(Vec<RawFeature>, Value)> {
    let raw = fs::read_to_string(&input.path)
        .with_context(|| format!("reading {}", input.path.display()))?;
    let doc: Value = serde_json::from_str(&raw)
        .with_context(|| format!("parsing JSON in {}", input.path.display()))?;
    if doc.get("purpose").and_then(Value::as_str) == Some("carnet-territoires") {
        ingest_carnet_territoires(&doc, layer_id, options)
            .with_context(|| format!("ingesting carnet-territoires {}", input.path.display()))
    } else if doc.get("type").and_then(Value::as_str) == Some("FeatureCollection") {
        ingest_geojson(&doc, &input.layer, layer_id, options)
            .with_context(|| format!("ingesting GeoJSON {}", input.path.display()))
    } else {
        bail!(
            "unsupported polygon input format in {} (expected carnet-territoires v1 or GeoJSON FeatureCollection)",
            input.path.display()
        );
    }
}

// ---------------------------------------------------------------------------
// STR (Sort-Tile-Recursive) R-tree packing.

fn str_pack<T>(mut items: Vec<T>, page_size: usize, bbox_of: impl Fn(&T) -> [i32; 4]) -> Vec<Vec<T>> {
    if items.is_empty() {
        return Vec::new();
    }
    if items.len() <= page_size {
        return vec![items];
    }
    let num_leaves = items.len().div_ceil(page_size);
    let slices_per_axis = (num_leaves as f64).sqrt().ceil().max(1.0) as usize;
    let slice_cap = slices_per_axis * page_size;
    items.sort_by_key(|item| {
        let b = bbox_of(item);
        (b[0] as i64) + (b[2] as i64)
    });
    let mut groups = Vec::with_capacity(num_leaves);
    let mut rest = items;
    while !rest.is_empty() {
        let take = rest.len().min(slice_cap);
        let tail = rest.split_off(take);
        let mut slice = rest;
        rest = tail;
        slice.sort_by_key(|item| {
            let b = bbox_of(item);
            (b[1] as i64) + (b[3] as i64)
        });
        while !slice.is_empty() {
            let page_take = slice.len().min(page_size);
            let page_tail = slice.split_off(page_take);
            groups.push(slice);
            slice = page_tail;
        }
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
    ensure!(!raw_features.is_empty(), "no polygon or line features found in inputs");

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
    let mut archive = Archive::new(pack_path.clone(), options.pack_bytes)?;

    // Build leaf pages via STR packing.
    let leaf_groups = str_pack(features, options.leaf_size, |f| f.bbox);
    let leaf_count = leaf_groups.len();
    let mut current_nodes = Vec::with_capacity(leaf_count);
    let mut total_bbox = [i32::MAX, i32::MAX, i32::MIN, i32::MIN];
    let mut total_raw_bytes = 0u64;
    for group in leaf_groups {
        let mut bbox = [i32::MAX, i32::MAX, i32::MIN, i32::MIN];
        let mut mask_lo = 0u32;
        let mut mask_hi = 0u32;
        for f in &group {
            bbox = bbox_union_i32(bbox, f.bbox);
            let (lo, hi) = layer_mask_from_id(f.layer_id);
            mask_lo |= lo;
            mask_hi |= hi;
        }
        total_bbox = bbox_union_i32(total_bbox, bbox);
        let feature_count = group.len() as u64;
        let encoded = encode_polygon_leaf(&group).map_err(|e| anyhow::anyhow!("{e}"))?;
        total_raw_bytes += encoded.len() as u64;
        let member = archive.insert(&encoded)?;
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

    // Build internal branch levels bottom-up.
    let mut current_kind = PolygonChildKind::Leaf;
    let mut branch_count = 0usize;
    let mut depth = 1usize;
    while current_nodes.len() > options.branch_size {
        let groups = str_pack(current_nodes, options.branch_size, |n| n.bbox);
        let mut next_nodes = Vec::with_capacity(groups.len());
        for group in groups {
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
            let encoded = encode_polygon_branch(current_kind, &specs);
            total_raw_bytes += encoded.len() as u64;
            let member = archive.insert(&encoded)?;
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

    // Seal data packs so every pack has its final SHA-256 filename before encoding root.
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
    let root_gz = gzip(&root_raw)?;
    let root_digest: [u8; 32] = Sha256::digest(&root_gz).into();
    let root_hex = hex(&root_digest);
    let root_file = format!("root.{}.bin.gz", &root_hex[..24]);
    fs::write(pack_path.join(&root_file), &root_gz)?;

    let mut total_pack_bytes = root_gz.len() as u64;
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
    let root_sha_file = sha256_hex(&root_gz);
    debug_assert_eq!(root_sha_file, root_hex);

    Ok(json!({
        "format": GEO_POLY_INDEX_FORMAT,
        "version": 1,
        "storage": "range-pack-v1",
        "compression": "gzip-member",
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
            "length": root_gz.len(),
            "logicalLength": root_raw.len(),
            "checksum": {
                "algorithm": "sha256",
                "value": root_hex
            }
        }
    }))
}

pub(crate) fn build_sidecar(
    out: &Path,
    config: &PolygonBuildConfig,
    pack_bytes: usize,
) -> Result<Value> {
    let inputs: Vec<PolygonInput> = config
        .inputs
        .iter()
        .map(|i| PolygonInput {
            layer: i.layer.clone(),
            path: i.path.clone(),
        })
        .collect();
    let options = PolygonBuildOptions {
        leaf_size: config.leaf_size,
        branch_size: config.branch_size,
        scale: config.scale,
        pack_bytes,
        lod_vertex_threshold: config.lod_vertex_threshold,
        lod_tolerance_degrees: config.lod_tolerance_degrees,
    };
    write_polygon_tree(out, &inputs, &options)
}

/// Build a standalone `geoPolygons` static index into a new or empty directory.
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
    let manifest = json!({
        "version": 1,
        "engine": "rangefind",
        "total": geo_polygons["feature_count"],
        "features": {
            "objectPointers": true,
            "checksummedObjects": true,
            "geoPolygons": true
        },
        "geoPolygons": geo_polygons
    });
    let bytes = serde_json::to_vec(&manifest)?;
    fs::write(out.join("manifest.json"), &bytes)?;
    fs::write(out.join("manifest.min.json"), &bytes)?;
    vacant()?;
    fs::rename(out, output)?;
    Ok(manifest)
}
