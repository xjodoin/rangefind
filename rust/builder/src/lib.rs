//! Rangefind 2.0 standalone parallel JSONL & native HTML static search builder.
mod browser;
mod filters;
pub mod html;
pub mod polygons;
mod storage;
mod suggest;
mod text;
mod vectors;

pub use html::{build_html, HtmlBuildOptions};
pub use polygons::{build_polygons, PolygonBuildConfig, PolygonBuildOptions, PolygonInput};

use anyhow::{ensure, Context, Result};
use flate2::read::MultiGzDecoder;
use rangefind::analysis::{create_analyzer, default_analysis_profile};
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    path::Path,
};

const IO_BUF_BYTES: usize = 256 * 1024;
const ROW_PARSE_BATCH_BYTES: usize = 4 << 20;

#[derive(Deserialize, Debug, Clone)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Field {
    pub name: String,
    pub path: String,
    pub weight: f64,
    pub b: f64,
    pub phrase: bool,
    pub phrase_weight: f64,
    pub index_chars: Option<usize>,
}
impl Default for Field {
    fn default() -> Self {
        Self {
            name: String::new(),
            path: String::new(),
            weight: 1.,
            b: 0.75,
            phrase: false,
            phrase_weight: 8.,
            index_chars: None,
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub name: String,
    #[serde(default)]
    pub path: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub sortable: Option<bool>,
}

#[derive(Deserialize, Debug, Clone)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub input: String,
    pub output: String,
    pub vectors: Vec<vectors::VectorField>,
    pub suggest: bool,
    pub browser_text: bool,
    pub id_path: String,
    pub url_path: String,
    pub display: Option<Vec<String>>,
    pub fields: Vec<Field>,
    pub facets: Vec<Filter>,
    pub numbers: Vec<Filter>,
    pub booleans: Vec<Filter>,
    pub analysis: Value,
    pub bm25f_k1: f64,
    pub initial_result_limit: usize,
    pub pack_bytes: usize,
    pub doc_chunk_size: usize,
    pub doc_value_chunk_size: Option<usize>,
    pub base_shard_depth: usize,
    pub max_shard_depth: usize,
    pub target_shard_postings: usize,
    pub body_index_chars: usize,
    pub geo_polygons: Option<PolygonBuildConfig>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            input: String::new(),
            output: String::new(),
            vectors: vec![],
            suggest: true,
            browser_text: true,
            id_path: "id".into(),
            url_path: "url".into(),
            display: None,
            fields: vec![
                Field {
                    name: "title".into(),
                    phrase: true,
                    weight: 4.5,
                    b: 0.55,
                    ..Default::default()
                },
                Field {
                    name: "body".into(),
                    ..Default::default()
                },
            ],
            facets: vec![],
            numbers: vec![],
            booleans: vec![],
            analysis: json!({}),
            bm25f_k1: 1.2,
            initial_result_limit: 20,
            pack_bytes: 8 << 20,
            doc_chunk_size: 2048,
            doc_value_chunk_size: None,
            base_shard_depth: 3,
            max_shard_depth: 5,
            target_shard_postings: 30000,
            body_index_chars: 0,
            geo_polygons: None,
        }
    }
}

pub(crate) fn path<'a>(row: &'a Value, key: &str, fallback: &str) -> &'a Value {
    let key = if key.is_empty() { fallback } else { key };
    key.split('.').fold(row, |v, k| &v[k])
}

pub(crate) fn string_value(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        Value::Array(a) => a.iter().map(string_value).collect::<Vec<_>>().join(" "),
        _ => v.to_string(),
    }
}

fn validate(c: &Config) -> Result<()> {
    ensure!(!c.fields.is_empty(), "at least one field is required");
    ensure!(c.bm25f_k1 > 0. && c.bm25f_k1 <= 1e4, "invalid bm25fK1");
    ensure!(
        c.pack_bytes > 0 && c.pack_bytes <= u32::MAX as usize,
        "invalid packBytes"
    );
    ensure!(
        c.doc_value_chunk_size.unwrap_or(c.doc_chunk_size) > 0,
        "zero chunk size"
    );
    ensure!(
        (1..=32).contains(&c.base_shard_depth)
            && (c.base_shard_depth..=32).contains(&c.max_shard_depth)
            && c.target_shard_postings > 0,
        "invalid shard settings"
    );
    let mut used = HashSet::new();
    for f in &c.fields {
        ensure!(
            !f.name.is_empty() && used.insert(&f.name),
            "missing or duplicate text field name"
        );
        ensure!(
            (0.0..=1.).contains(&f.b)
                && (0.0..=1e6).contains(&f.weight)
                && (0.0..=1e6).contains(&f.phrase_weight),
            "invalid field weighting for {}",
            f.name
        );
    }
    used.clear();
    for f in c.facets.iter().chain(&c.numbers).chain(&c.booleans) {
        ensure!(
            !f.name.is_empty() && used.insert(&f.name),
            "missing or duplicate filter name"
        );
    }
    Ok(())
}

/// Streaming line-buffer JSONL ingestion with parallel Rayon batch parsing.
/// Reuses one `Vec<u8>` buffer per batch so lines are parsed directly from
/// contiguous slices without per-line `String` allocations.
fn read_rows(input: &Path) -> Result<Vec<Value>> {
    let mut source = BufReader::with_capacity(
        IO_BUF_BYTES,
        File::open(input).with_context(|| format!("reading {}", input.display()))?,
    );
    let body: Box<dyn Read> = if source.fill_buf()?.starts_with(&[31, 139]) {
        Box::new(MultiGzDecoder::new(source))
    } else {
        Box::new(source)
    };
    let mut reader = BufReader::with_capacity(IO_BUF_BYTES, body);
    let mut slab = Vec::with_capacity(ROW_PARSE_BATCH_BYTES.min(8 << 20));
    let mut spans: Vec<(usize, usize, usize)> = Vec::with_capacity(4096);
    let mut rows = Vec::new();
    let mut line_no = 0usize;

    let flush = |slab: &mut Vec<u8>,
                 spans: &mut Vec<(usize, usize, usize)>,
                 rows: &mut Vec<Value>|
     -> Result<()> {
        if spans.is_empty() {
            return Ok(());
        }
        let parsed: Vec<Value> = spans
            .par_iter()
            .map(|&(start, end, ln)| {
                let slice = &slab[start..end];
                let row: Value = serde_json::from_slice(slice)
                    .with_context(|| format!("invalid JSON on line {ln}"))?;
                ensure!(row.is_object(), "expected an object on line {ln}");
                Ok(row)
            })
            .collect::<Result<_>>()?;
        rows.extend(parsed);
        slab.clear();
        spans.clear();
        Ok(())
    };

    loop {
        let start = slab.len();
        let read = reader.read_until(b'\n', &mut slab)?;
        if read == 0 {
            break;
        }
        line_no += 1;
        let mut end = slab.len();
        if end > start && slab[end - 1] == b'\n' {
            end -= 1;
        }
        if end > start && slab[end - 1] == b'\r' {
            end -= 1;
        }
        if slab[start..end].iter().all(|b| b.is_ascii_whitespace()) {
            slab.truncate(start);
            continue;
        }
        spans.push((start, end, line_no));
        if slab.len() >= ROW_PARSE_BATCH_BYTES {
            flush(&mut slab, &mut spans, &mut rows)?;
        }
    }
    flush(&mut slab, &mut spans, &mut rows)?;

    ensure!(
        !rows.is_empty() && rows.len() <= i32::MAX as usize,
        "invalid document count"
    );
    Ok(rows)
}

fn display(rows: &[Value], c: &Config) -> Result<Vec<Value>> {
    // When `display` is unset, skip cloning top-level vector/embedding keys so
    // huge float arrays are never copied into document display pages.
    let vector_keys: HashSet<&str> = c
        .vectors
        .iter()
        .map(|v| {
            let p = if v.path.is_empty() {
                v.name.as_str()
            } else {
                v.path.as_str()
            };
            p.split('.').next().unwrap_or(p)
        })
        .collect();

    let mut ids = HashSet::with_capacity(rows.len());
    let mut docs = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let url = path(row, &c.url_path, "url");
        let id = path(row, &c.id_path, "id");
        let id = if id.is_null() { url } else { id };
        ensure!(
            id.is_string() || id.is_number(),
            "document {} needs an id or URL",
            index + 1
        );
        let id = string_value(id);
        ensure!(
            !id.trim().is_empty() && ids.insert(id.clone()),
            "empty or duplicate id at document {}",
            index + 1
        );
        let mut doc = if let Some(fields) = &c.display {
            let mut map = Map::with_capacity(fields.len() + 4);
            for key in fields {
                let value = path(row, key, "");
                if !value.is_null() {
                    map.insert(key.clone(), value.clone());
                }
            }
            Value::Object(map)
        } else if let Some(obj) = row.as_object() {
            let mut map = Map::with_capacity(obj.len() + 4);
            for (k, v) in obj {
                if !vector_keys.contains(k.as_str()) {
                    map.insert(k.clone(), v.clone());
                }
            }
            Value::Object(map)
        } else {
            json!({})
        };
        doc["index"] = json!(index);
        doc["id"] = json!(id);
        doc["url"] = json!(string_value(url));
        let title = c
            .fields
            .iter()
            .find(|f| f.name == "title")
            .map_or(&row["title"], |f| path(row, &f.path, &f.name));
        doc["title"] = if title.is_null() {
            json!(id)
        } else {
            json!(string_value(title))
        };
        docs.push(doc);
    }
    Ok(docs)
}

/// Build into a new or empty directory from a JSONL (or `.jsonl.gz`) file.
/// A failed build never replaces a live index.
pub fn build(input: &Path, output: &Path, c: &Config) -> Result<Value> {
    validate(c)?;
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
    let rows = read_rows(input)?;
    build_from_rows_inner(rows, output, c)
}

/// Build directly from already-parsed document rows (used by the native HTML crawler).
pub fn build_from_rows(rows: Vec<Value>, output: &Path, c: &Config) -> Result<Value> {
    validate(c)?;
    ensure!(
        !rows.is_empty() && rows.len() <= i32::MAX as usize,
        "invalid document count"
    );
    build_from_rows_inner(rows, output, c)
}

fn build_from_rows_inner(rows: Vec<Value>, output: &Path, c: &Config) -> Result<Value> {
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
    let docs = display(&rows, c)?;
    let mut analysis = default_analysis_profile();
    analysis.as_object_mut().unwrap().extend(
        c.analysis
            .as_object()
            .context("analysis must be an object")?
            .clone(),
    );
    let analyzer = create_analyzer(&analysis).map_err(|e| anyhow::anyhow!("{e}"))?;
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let stage = tempfile::tempdir_in(parent)?;
    let out = stage.path();

    let mut manifest = json!({
        "version": 1,
        "engine": "rangefind",
        "total": rows.len(),
        "analysis": analysis,
        "features": {
            "objectPointers": true,
            "checksummedObjects": true,
            "denseDocPointers": true,
            "rangeDirectoryV2": true
        },
        "search": { "postingOrder": "doc-id" },
        "block_filters": [],
        "sorts": [],
        "initial_results": &docs[..docs.len().min(c.initial_result_limit)],
    });

    // Execute every independent build stage concurrently via `rayon::scope`.
    // Each stage writes exclusively to its own disjoint subdirectory under `out`.
    let mut docs_res: Option<Result<Value>> = None;
    let mut suggest_res: Option<Result<Value>> = None;
    let mut vectors_res: Option<Result<Value>> = None;
    let mut text_res: Option<Result<Value>> = None;
    let mut filters_res: Option<Result<Value>> = None;
    let mut poly_res: Option<Result<Value>> = None;

    let browser_gzip = c.browser_text
        && browser::browser_text_languages(&analyzer).is_some()
        && c.vectors.is_empty()
        && rows.len() <= 50_000;

    rayon::scope(|scope| {
        scope.spawn(|_| {
            docs_res = Some(storage::documents(out, &docs, c.pack_bytes, browser_gzip));
        });
        if c.suggest {
            scope.spawn(|_| {
                let mut meta = json!({});
                suggest_res = Some(suggest::index(&docs, c, out, &mut meta).map(|()| meta));
            });
        }
        if !c.vectors.is_empty() {
            scope.spawn(|_| {
                let mut meta = json!({});
                vectors_res = Some(vectors::index(&rows, c, out, &mut meta).map(|()| meta));
            });
        }
        scope.spawn(|_| {
            let mut meta = json!({ "search": { "postingOrder": "doc-id" } });
            text_res = Some(text::index(&rows, c, &analyzer, out, &mut meta).map(|()| meta));
        });
        scope.spawn(|_| {
            let mut meta = json!({ "features": {}, "lazy_manifests": {} });
            filters_res = Some(filters::index(&rows, c, out, &mut meta, browser_gzip).map(|()| meta));
        });
        if let Some(poly_cfg) = &c.geo_polygons {
            scope.spawn(|_| {
                poly_res = Some(polygons::build_sidecar(out, poly_cfg, c.pack_bytes));
            });
        }
    });

    manifest["docs"] = docs_res.expect("docs stage ran")?;
    if let Some(res) = suggest_res {
        let mut meta = res?;
        if let Some(auth) = meta.get_mut("authority") {
            manifest["authority"] = auth.take();
        }
    }
    if let Some(res) = vectors_res {
        let mut meta = res?;
        if let Some(vecs) = meta.get_mut("vectors") {
            manifest["vectors"] = vecs.take();
        }
    }
    {
        let tmeta = text_res.expect("text stage ran")?;
        if let Value::Object(obj) = tmeta {
            for (k, v) in obj {
                if k == "search" {
                    if let (Some(dst), Value::Object(src)) =
                        (manifest["search"].as_object_mut(), v)
                    {
                        for (sk, sv) in src {
                            dst.insert(sk, sv);
                        }
                    }
                } else {
                    manifest[k] = v;
                }
            }
        }
    }
    {
        let fmeta = filters_res.expect("filters stage ran")?;
        if let Value::Object(obj) = fmeta {
            for (k, v) in obj {
                if k == "features" {
                    if let (Some(dst), Value::Object(src)) =
                        (manifest["features"].as_object_mut(), v)
                    {
                        for (fk, fv) in src {
                            dst.insert(fk, fv);
                        }
                    }
                } else if k == "lazy_manifests" {
                    if let Value::Object(src) = v {
                        if !src.is_empty() {
                            if !manifest.get("lazy_manifests").is_some_and(Value::is_object) {
                                manifest["lazy_manifests"] = json!({});
                            }
                            let dst = manifest["lazy_manifests"].as_object_mut().unwrap();
                            for (lk, lv) in src {
                                dst.insert(lk, lv);
                            }
                        }
                    }
                } else {
                    manifest[k] = v;
                }
            }
        }
    }
    if let Some(res) = poly_res {
        manifest["geoPolygons"] = res?;
        manifest["features"]["geoPolygons"] = json!(true);
    }

    let bytes = serde_json::to_vec(&manifest)?;
    fs::write(out.join("manifest.json"), &bytes)?;
    let mut min_manifest = manifest.clone();
    if let Some(bt) = min_manifest.get_mut("browserText").and_then(Value::as_object_mut) {
        if let Some(buckets) = bt.get("buckets").and_then(Value::as_array) {
            let mut hashes = Vec::with_capacity(buckets.len());
            let mut all_compact = true;
            for b in buckets {
                let enc = b.get("encoding").and_then(Value::as_str);
                let sha = b.get("sha256").and_then(Value::as_str);
                let file = b.get("file").and_then(Value::as_str);
                if enc == Some("gzip") {
                    if let (Some(hex_sha), Some(file_name)) = (sha, file) {
                        if hex_sha.len() == 64 && file_name == format!("browser/{}.bin", &hex_sha[..16]) {
                            if let Some(digest_bytes) = decode_hex_32(hex_sha) {
                                hashes.push(Value::String(base64_encode(&digest_bytes)));
                                continue;
                            }
                        }
                    }
                }
                all_compact = false;
                break;
            }
            if all_compact && !hashes.is_empty() {
                bt.remove("buckets");
                bt.insert("hashes".to_owned(), Value::Array(hashes));
            }
        }
    }
    let min_bytes = serde_json::to_vec(&min_manifest)?;
    fs::write(out.join("manifest.min.json"), &min_bytes)?;
    vacant()?;
    fs::rename(out, output)?;
    Ok(manifest)
}

fn decode_hex_32(s: &str) -> Option<[u8; 32]> {
    let b = s.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(b[2 * i])?;
        let lo = hex_nibble(b[2 * i + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        out.push(TABLE[b0 >> 2] as char);
        out.push(TABLE[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        out.push(if chunk.len() > 1 { TABLE[((b1 & 0x0f) << 2) | (b2 >> 6)] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[b2 & 0x3f] as char } else { '=' });
    }
    out
}
