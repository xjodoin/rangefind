//! A standalone, in-memory JSONL builder for small static search sites.
mod browser;
mod filters;
pub mod polygons;
mod storage;
mod suggest;
mod text;
mod vectors;

pub use polygons::{build_polygons, PolygonBuildConfig, PolygonBuildOptions, PolygonInput};

use anyhow::{ensure, Context, Result};
use flate2::read::MultiGzDecoder;
use rangefind::analysis::{create_analyzer, default_analysis_profile};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    path::Path,
};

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
#[derive(Deserialize, Debug)]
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
fn path<'a>(row: &'a Value, key: &str, fallback: &str) -> &'a Value {
    let key = if key.is_empty() { fallback } else { key };
    key.split('.').fold(row, |v, key| &v[key])
}
fn string_value(v: &Value) -> String {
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

fn read_rows(input: &Path) -> Result<Vec<Value>> {
    let mut source =
        BufReader::new(File::open(input).with_context(|| format!("reading {}", input.display()))?);
    let body: Box<dyn Read> = if source.fill_buf()?.starts_with(&[31, 139]) {
        Box::new(MultiGzDecoder::new(source))
    } else {
        Box::new(source)
    };
    let mut rows = Vec::new();
    for (i, line) in BufReader::new(body).lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(&line)
            .with_context(|| format!("invalid JSON on line {}", i + 1))?;
        ensure!(row.is_object(), "expected an object on line {}", i + 1);
        rows.push(row);
    }
    ensure!(
        !rows.is_empty() && rows.len() <= i32::MAX as usize,
        "invalid document count"
    );
    Ok(rows)
}
fn display(rows: &[Value], c: &Config) -> Result<Vec<Value>> {
    let mut ids = HashSet::new();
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
            let mut doc = json!({});
            for key in fields {
                let value = path(row, key, "");
                if !value.is_null() {
                    doc[key] = value.clone();
                }
            }
            doc
        } else {
            row.clone()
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

/// Build into a new or empty directory. A failed build never replaces a live index.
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
        "version":1,"engine":"rangefind","total":rows.len(),"analysis":analysis,
        "features":{"objectPointers":true,"checksummedObjects":true,"denseDocPointers":true,"rangeDirectoryV2":true},
        "search":{"postingOrder":"doc-id"},"block_filters":[],"sorts":[],
        "initial_results":&docs[..docs.len().min(c.initial_result_limit)],
    });
    // Document compression and title suggestions operate on the display
    // rows independently of text analysis. All writers finish in staging
    // before the manifest is published, including on a failed build.
    std::thread::scope(|scope| -> Result<()> {
        let documents = scope.spawn(|| storage::documents(out, &docs, c.pack_bytes));
        let suggestions = scope.spawn(|| -> Result<Value> {
            let mut meta = json!({});
            if c.suggest {
                suggest::index(&docs, c, out, &mut meta)?;
            }
            Ok(meta)
        });
        vectors::index(&rows, c, out, &mut manifest)?;
        text::index(&rows, c, &analyzer, out, &mut manifest)?;
        filters::index(&rows, c, out, &mut manifest)?;
        manifest["docs"] = documents.join().expect("document writer panicked")?;
        if c.suggest {
            manifest["authority"] =
                suggestions.join().expect("suggestion writer panicked")?["authority"].take();
        }
        if let Some(poly_cfg) = &c.geo_polygons {
            manifest["geoPolygons"] = polygons::build_sidecar(out, poly_cfg, c.pack_bytes)?;
            manifest["features"]["geoPolygons"] = json!(true);
        }
        Ok(())
    })?;
    let bytes = serde_json::to_vec(&manifest)?;
    fs::write(out.join("manifest.json"), &bytes)?;
    fs::write(out.join("manifest.min.json"), bytes)?;
    vacant()?;
    fs::rename(out, output)?;
    Ok(manifest)
}
