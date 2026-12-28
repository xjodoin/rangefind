//! Result hydration: dense doc-id pointer table + packed docs, or columnar
//! doc pages (`RFPC` v1/v2/v3/v4) with selective row decoding, cached
//! `PageLayout`, and reused Zstd `DCtx`.

#[cfg(feature = "spatial-pages")]
mod spatial;

use std::rc::Rc;

use rustc_hash::{FxHashMap, FxHashSet};
use serde_json::{json, Map, Value};

use crate::codec::doc_pages::{self, DocPagePointerMeta};
use crate::codec::doc_pointers::{self, DocPointerMeta};
use crate::error::{Error, Result};
use crate::pointer::Pointer;
use crate::util::json::{num, path, to_number, truthy};

use super::index::IndexEngine;
use super::io::inflate_object;
#[cfg(feature = "zstd-pages")]
mod zstd_pages;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreferDocPages {
    Unset,
    Auto,
    Yes,
    Force,
    No,
}

#[derive(Clone, Debug)]
pub struct ResultContext {
    pub preview: Option<bool>,
    pub has_text_terms: bool,
    pub prefer_doc_pages: PreferDocPages,
    pub lane: String,
    pub pages: usize,
    pub rows: usize,
    pub overfetch_docs: usize,
    pub adaptive: bool,
    pub forced: bool,
}

impl ResultContext {
    pub fn new(has_text_terms: bool, prefer_doc_pages: PreferDocPages) -> Self {
        ResultContext {
            preview: None,
            has_text_terms,
            prefer_doc_pages,
            lane: String::new(),
            pages: 0,
            rows: 0,
            overfetch_docs: 0,
            adaptive: false,
            forced: false,
        }
    }

    pub fn from_json(value: &Value) -> Self {
        let prefer = match value.get("preferDocPages") {
            Some(Value::String(text)) if text == "force" => PreferDocPages::Force,
            Some(Value::String(text)) if text == "auto" => PreferDocPages::Auto,
            Some(Value::Bool(true)) => PreferDocPages::Yes,
            Some(Value::Bool(false)) => PreferDocPages::No,
            _ => PreferDocPages::Unset,
        };
        let mut context = ResultContext::new(truthy(value.get("hasTextTerms").unwrap_or(&Value::Null)), prefer);
        context.preview = value.get("preview").and_then(Value::as_bool);
        context
    }

    pub fn stats(&self, out: &mut Map<String, Value>, full: bool) {
        if self.lane.is_empty() {
            out.insert("docPayloadLane".into(), Value::Null);
        } else {
            out.insert("docPayloadLane".into(), Value::from(self.lane.clone()));
        }
        out.insert("docPayloadPages".into(), Value::from(self.pages));
        out.insert("docPayloadOverfetchDocs".into(), Value::from(self.overfetch_docs));
        if full {
            out.insert("docPayloadAdaptive".into(), Value::from(self.adaptive));
            out.insert("docPayloadForced".into(), Value::from(self.forced));
        }
    }
}

pub(super) struct PageSegment {
    pub(super) start: usize,
    pub(super) page_start: usize,
    pub(super) size: usize,
}

pub(super) struct PageLayout(pub(super) Vec<PageSegment>);

impl PageLayout {
    pub(super) fn parse(meta: &Value) -> Result<Self> {
        let number = |v: &Value| v.as_u64().and_then(|n| usize::try_from(n).ok()).ok_or_else(|| Error::new("Invalid Rangefind doc page segment."));
        let mut segments: Vec<PageSegment> = Vec::new();
        if let Some(rows) = meta["segments"].as_array() {
            for row in rows {
                let start = number(&row["start"])?;
                let page_start = number(&row["page_start"])?;
                let size = number(&row["page_size"])?;
                let valid = match segments.last() {
                    None => start == 0 && page_start == 0,
                    Some(prev) => start > prev.start && prev.page_start.checked_add((start - prev.start).div_ceil(prev.size)) == Some(page_start),
                };
                if !valid || size == 0 {
                    return Err(Error::new("Invalid Rangefind doc page segment."));
                }
                segments.push(PageSegment { start, page_start, size });
            }
        }
        if segments.is_empty() {
            let size = number(&meta["page_size"])?;
            if size == 0 {
                return Err(Error::new("Invalid Rangefind doc page size."));
            }
            segments.push(PageSegment { start: 0, page_start: 0, size });
        }
        Ok(Self(segments))
    }

    #[inline]
    pub(super) fn page(&self, index: usize) -> usize {
        let s = &self.0[self.0.partition_point(|row| row.start <= index) - 1];
        s.page_start + (index - s.start) / s.size
    }

    #[inline]
    pub(super) fn segment(&self, page: usize) -> &PageSegment {
        &self.0[self.0.partition_point(|row| row.page_start <= page) - 1]
    }

    #[inline]
    pub(super) fn first(&self, page: usize) -> usize {
        let s = self.segment(page);
        s.start + (page - s.page_start) * s.size
    }
}

struct DocPagePlan {
    pages: Vec<usize>,
    layout: Rc<PageLayout>,
    payload_docs: usize,
    adaptive: bool,
    forced: bool,
}

pub type Row = (i32, f64);

impl IndexEngine {
    fn cached_page_layout(&self, meta: &Value, extra: bool) -> Result<Rc<PageLayout>> {
        let slot = if extra { &self.extra_page_layout } else { &self.primary_page_layout };
        if let Some(layout) = slot.borrow().clone() {
            return Ok(layout);
        }
        let layout = Rc::new(PageLayout::parse(meta)?);
        *slot.borrow_mut() = Some(layout.clone());
        Ok(layout)
    }

    /// Ensure optional custom per-corpus Zstd dictionary is fetched once.
    #[cfg(feature = "zstd-pages")]
    async fn ensure_custom_zstd_dict(&self, meta: &Value) -> Result<()> {
        if self.custom_zstd_dict.borrow().is_some() {
            return Ok(());
        }
        let Some(dict_file) = meta.get("dictionary_file").and_then(Value::as_str).filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        let dict_id = meta.get("dictionary").and_then(Value::as_str).unwrap_or(dict_file).to_owned();
        let bytes = self.io.fetch(&self.url(dict_file)).await?;
        self.set_custom_zstd_dict(dict_id, bytes.to_vec());
        Ok(())
    }

    fn doc_page_plan(&self, indexes: &[i32], context: &ResultContext, meta: &Value, extra: bool) -> Result<Option<DocPagePlan>> {
        let page_only = extra || !truthy(&self.manifest_at(&["docs", "pointers", "file"]));
        let hard_forced = page_only || context.prefer_doc_pages == PreferDocPages::Force;
        let forced = hard_forced || context.prefer_doc_pages == PreferDocPages::Yes;
        let adaptive = self.options.text_doc_page_hydration
            && (context.prefer_doc_pages == PreferDocPages::Auto || (context.prefer_doc_pages == PreferDocPages::Unset && context.has_text_terms));
        if path(meta, &["pointers", "file"]).as_str().map(str::is_empty).unwrap_or(true) || (!forced && !adaptive) {
            return Ok(None);
        }
        if indexes.is_empty() && !page_only {
            return Ok(None);
        }
        let layout = self.cached_page_layout(meta, extra)?;
        let page_size = layout.0[0].size;
        let mut pages: Vec<usize> = indexes.iter().map(|index| (*index).max(0) as usize).collect();
        pages.sort_unstable();
        pages.dedup();
        let unique_docs = pages.len();
        for index in &mut pages {
            *index = layout.page(*index);
        }
        pages.dedup();
        let payload_docs = pages.iter().fold(0usize, |sum, page| sum.saturating_add(layout.segment(*page).size));
        let configured = {
            let value = to_number(meta.get("max_overfetch_docs").unwrap_or(&Value::Null));
            if truthy(meta.get("max_overfetch_docs").unwrap_or(&Value::Null)) { value } else { 16.0 }.max(1.0)
        };
        let max_overfetch = if forced { configured } else { self.options.text_doc_page_max_overfetch_docs.unwrap_or(configured).max(1.0) };
        let max_payload_docs = (page_size as f64).max(unique_docs as f64 * max_overfetch);
        if !hard_forced && payload_docs as f64 > max_payload_docs {
            return Ok(None);
        }
        if !forced && pages.len() * 2 >= unique_docs * 3 {
            return Ok(None);
        }
        Ok(Some(DocPagePlan { pages, layout, payload_docs, adaptive: !forced, forced: hard_forced }))
    }

    async fn load_doc_pointers(&self, indexes: &[usize]) -> Result<()> {
        let meta_value = self.manifest_at(&["docs", "pointers"]);
        let Some(file) = meta_value.get("file").and_then(Value::as_str).map(str::to_string) else {
            return Err(Error::new("Rangefind index is missing dense doc pointers."));
        };
        let order = meta_value.get("order").and_then(Value::as_str).unwrap_or("doc-id");
        if order != "doc-id" {
            return Err(Error::new(format!("Unsupported Rangefind doc pointer order {order}")));
        }
        let meta = DocPointerMeta::from_json(&meta_value);
        let pack_table: Vec<String> = string_table(meta_value.get("pack_table"));
        let items = indexes
            .iter()
            .map(|index| (*index, Pointer::new(&file, meta.data_offset as u64 + (*index * meta.record_bytes) as u64, meta.record_bytes as u64)))
            .collect();
        self.load_batch(&self.doc_pointer_cache, items, &self.options.range_plans.doc_pointers, |pack| self.url(pack), |_, _, slice| {
            doc_pointers::decode_doc_pointer_record(&slice, 0, &meta, &pack_table)
        })
        .await
        .map(|_| ())
    }

    async fn load_packed_docs(&self, indexes: &[i32]) -> Result<Vec<Value>> {
        let mut seen = FxHashSet::default();
        let mut unique: Vec<usize> = Vec::with_capacity(indexes.len());
        for index in indexes {
            let idx = (*index).max(0) as usize;
            if seen.insert(idx) {
                unique.push(idx);
            }
        }
        self.load_doc_pointers(&unique).await?;
        let mut items = Vec::new();
        for index in &unique {
            if self.packed_doc_cache.has(index) {
                continue;
            }
            let pointer = self.doc_pointer_cache.get(index).ok_or_else(|| Error::new("doc pointer missing"))?.await?;
            items.push((*index, pointer));
        }
        let verify = self.verify_checksums;
        self.load_batch(
            &self.packed_doc_cache,
            items,
            &self.options.range_plans.docs,
            |pack| self.url(&format!("docs/packs/{pack}")),
            |index, pointer, slice| {
                let inflated = inflate_object(&slice, pointer, &format!("doc {index}"), verify)?;
                Ok(serde_json::from_slice::<Value>(&inflated)?)
            },
        )
        .await?;
        let mut out = Vec::with_capacity(indexes.len());
        for index in indexes {
            let key = (*index).max(0) as usize;
            out.push(self.packed_doc_cache.get(&key).ok_or_else(|| Error::new("doc missing"))?.await?);
        }
        Ok(out)
    }

    async fn load_doc_pages(&self, indexes: &[i32], plan: &DocPagePlan, meta_value: &Value, extra: bool) -> Result<Vec<Value>> {
        let (pointers, cache, raw_cache, default_path) = if extra {
            (&self.extra_page_pointer_cache, &self.extra_page_cache, &self.extra_page_raw_cache, "docs/extra-packs/")
        } else {
            (&self.doc_page_pointer_cache, &self.doc_page_cache, &self.doc_page_raw_cache, "docs/page-packs/")
        };
        let encoding = meta_value.get("encoding").and_then(Value::as_str).unwrap_or("");
        let address_v2 = !extra && encoding == doc_pages::DOC_PAGE_ADDRESS_ENCODING;
        let street_v3 = !extra && encoding == doc_pages::DOC_PAGE_STREET_ENCODING;
        let v4 = encoding == doc_pages::DOC_PAGE_V4_ENCODING;
        if encoding != doc_pages::DOC_PAGE_ENCODING && !address_v2 && !street_v3 && !v4 {
            return Err(Error::new(format!(
                "Unsupported Rangefind doc page encoding {}.",
                if encoding.is_empty() { "unknown" } else { encoding }
            )));
        }
        #[cfg(feature = "zstd-pages")]
        self.ensure_custom_zstd_dict(meta_value).await?;

        let packs_path = meta_value.get("packs_path").and_then(Value::as_str).unwrap_or(default_path);
        let pointer_meta_value = meta_value.get("pointers").cloned().unwrap_or(Value::Null);
        let Some(file) = pointer_meta_value.get("file").and_then(Value::as_str).map(str::to_string) else {
            return Err(Error::new("Rangefind index is missing dense doc page pointers."));
        };
        let pointer_meta = DocPagePointerMeta::from_json(&pointer_meta_value);
        let pack_table = string_table(pointer_meta_value.get("pack_table"));
        let mut items = Vec::new();
        for page in &plan.pages {
            #[cfg(feature = "spatial-pages")]
            if pointer_meta_value["order"] == "hilbert-96-v2" {
                break;
            }
            if cache.has(page) || raw_cache.has(page) {
                continue;
            }
            if *page >= pointer_meta.count {
                return Err(Error::new(format!("Rangefind doc page {page} is outside the index.")));
            }
            items.push((*page, Pointer::new(&file, pointer_meta.data_offset as u64 + (*page * pointer_meta.record_bytes) as u64, pointer_meta.record_bytes as u64)));
        }
        self.load_batch(pointers, items, &self.options.range_plans.doc_page_pointers, |pack| self.url(pack), |_, _, slice| {
            doc_pages::decode_doc_page_pointer_record(&slice, 0, &pointer_meta, &pack_table)
        })
        .await?;

        let fields: Vec<Value> = meta_value.get("fields").and_then(Value::as_array).cloned().unwrap_or_default();
        // Map each page to the exact relative row indices requested (enables selective decoding!).
        let mut wanted_rows_by_page: FxHashMap<usize, Vec<usize>> = FxHashMap::default();
        for &index in indexes {
            let idx = index.max(0) as usize;
            let page_index = plan.layout.page(idx);
            let rel = idx - plan.layout.first(page_index);
            wanted_rows_by_page.entry(page_index).or_default().push(rel);
        }

        let decode_selected = |inflated: &[u8], start: usize, want: &[usize]| -> Result<Vec<(usize, Value)>> {
            if v4 {
                doc_pages::decode_doc_page_v4_rows(inflated, &fields, start, want)
            } else if extra {
                let names: Vec<String> = fields.iter().map(|f| f.as_str().unwrap_or("").to_string()).collect();
                doc_pages::decode_columns_selected(inflated, &names, start, false, false, want)
            } else if street_v3 {
                doc_pages::decode_street_page_rows(inflated, &fields, start, &meta_value["numeric_deltas"], want)
            } else {
                doc_pages::decode_primary_page_rows(inflated, &fields, start, &meta_value["numeric_deltas"], address_v2, want)
            }
        };

        let mut page_items = Vec::new();
        let mut uncached_pages = Vec::new();
        let mut selective_results: FxHashMap<(usize, usize), Value> = FxHashMap::default();
        for page in &plan.pages {
            if cache.has(page) {
                continue;
            }
            if let Some(promise) = raw_cache.get(page) {
                let inflated = promise.await?;
                let start = plan.layout.first(*page);
                let page_size = plan.layout.segment(*page).size;
                let want = wanted_rows_by_page.get(page).map(Vec::as_slice).unwrap_or(&[]);
                if want.len() * 2 < page_size && !want.is_empty() {
                    for (rel, doc) in decode_selected(&inflated, start, want)? {
                        selective_results.insert((*page, rel), doc);
                    }
                } else {
                    let rows = if v4 {
                        doc_pages::decode_doc_page_v4(&inflated, &fields, start)?
                    } else if extra {
                        doc_pages::decode_doc_page_columns(&inflated, &fields, start)?
                    } else if street_v3 {
                        doc_pages::decode_street_page(&inflated, &fields, start, &meta_value["numeric_deltas"])?
                    } else {
                        doc_pages::decode_primary_page(&inflated, &fields, start, &meta_value["numeric_deltas"], address_v2)?
                    };
                    cache.set(*page, crate::rt::Promise::resolved(Rc::new(rows)));
                }
                continue;
            }
            let pointer = pointers.get(page).ok_or_else(|| Error::new("doc page pointer missing"))?.await?;
            page_items.push((*page, pointer));
            uncached_pages.push(*page);
        }

        let verify = self.verify_checksums;
        // Selective fast-path: if uncached pages only need a subset of rows, decode
        // directly while caching the inflated page bytes for warm reuse.
        if !page_items.is_empty() {
            let groups = crate::pointer::group_ranges(
                page_items.into_iter().map(|(page, ptr)| (ptr, page)).collect(),
                &self.options.range_plans.doc_pages,
            );
            #[cfg(feature = "zstd-pages")]
            let custom_dict_owned = self.custom_zstd_dict.borrow().clone();
            let results_cell = std::cell::RefCell::new(&mut selective_results);
            let fetch_res = self
                .io
                .read_range_groups(
                    groups,
                    |group| self.url(&format!("{packs_path}{}", group.pack)),
                    |group, buffer| {
                        for (pointer, page) in &group.items {
                            let slice = super::io::group_item_bytes(&buffer, group.start, pointer);
                            #[cfg(feature = "zstd-pages")]
                            let inflated = {
                                let cd = custom_dict_owned.as_ref().map(|(id, b)| (id.as_str(), b.as_slice()));
                                zstd_pages::inflate_page_with_cached_dctx(
                                    &self.io.zstd_decoder,
                                    meta_value,
                                    &slice,
                                    pointer,
                                    &format!("doc page {page}"),
                                    verify,
                                    cd,
                                )?
                            };
                            #[cfg(not(feature = "zstd-pages"))]
                            let inflated = inflate_object(&slice, pointer, &format!("doc page {page}"), verify)?;
                            let start = plan.layout.first(*page);
                            let page_size = plan.layout.segment(*page).size;
                            let want = wanted_rows_by_page.get(page).map(Vec::as_slice).unwrap_or(&[]);
                            if want.len() * 2 < page_size && !want.is_empty() {
                                // Cache inflated bytes so warm queries skip HTTP completely.
                                raw_cache.set(*page, crate::rt::Promise::resolved(inflated.clone()));
                                let rows = decode_selected(&inflated, start, want)?;
                                let mut map = results_cell.borrow_mut();
                                for (rel, doc) in rows {
                                    map.insert((*page, rel), doc);
                                }
                            } else {
                                let rows = if v4 {
                                    doc_pages::decode_doc_page_v4(&inflated, &fields, start)?
                                } else if extra {
                                    doc_pages::decode_doc_page_columns(&inflated, &fields, start)?
                                } else if street_v3 {
                                    doc_pages::decode_street_page(&inflated, &fields, start, &meta_value["numeric_deltas"])?
                                } else {
                                    doc_pages::decode_primary_page(&inflated, &fields, start, &meta_value["numeric_deltas"], address_v2)?
                                };
                                cache.set(*page, crate::rt::Promise::resolved(Rc::new(rows)));
                            }
                        }
                        Ok(())
                    },
                )
                .await;
            if let Err(error) = fetch_res {
                self.io.merged_ranges.invalidate(&self.url(&file));
                for page in &uncached_pages {
                    if !cache.has(page) && !raw_cache.has(page) {
                        pointers.delete(page);
                    }
                }
                return Err(error);
            }
        }

        let mut out = Vec::with_capacity(indexes.len());
        for index in indexes {
            let index = (*index).max(0) as usize;
            let page_index = plan.layout.page(index);
            let rel = index - plan.layout.first(page_index);
            if let Some(doc) = selective_results.get(&(page_index, rel)) {
                out.push(doc.clone());
                continue;
            }
            let page = cache.get(&page_index).ok_or_else(|| Error::new("doc page missing"))?.await?;
            match page.get(rel) {
                Some(doc) if !doc.is_null() => out.push(doc.clone()),
                _ => return Err(Error::new(format!("Rangefind doc page {page_index} is missing document {index}."))),
            }
        }
        Ok(out)
    }

    pub async fn load_docs(&self, indexes: &[i32], context: &mut ResultContext) -> Result<Vec<Value>> {
        let pages = self.manifest_at(&["docs", "pages"]);
        #[cfg(not(feature = "spatial-pages"))]
        if pages["pointers"]["order"] == "hilbert-96-v2" {
            return Err(Error::new("This index requires the spatial-pages feature."));
        }
        #[cfg(not(feature = "zstd-pages"))]
        if pages["compression"] == "gzip-or-zstd-v2" {
            return Err(Error::new("This index requires the zstd-pages feature."));
        }
        #[cfg(feature = "spatial-pages")]
        let (pages, physical) = {
            let mut pages = pages;
            let physical = self.spatial_indexes(indexes, &mut pages).await?;
            (pages, physical)
        };
        #[cfg(feature = "spatial-pages")]
        let selected = physical.as_deref().unwrap_or(indexes);
        #[cfg(not(feature = "spatial-pages"))]
        let selected = indexes;
        let plan = self.doc_page_plan(selected, context, &pages, false)?;
        context.lane = if plan.is_some() { "docPages" } else { "packedDocs" }.to_string();
        context.pages = plan.as_ref().map(|p| p.pages.len()).unwrap_or(0);
        context.rows = indexes.len();
        context.overfetch_docs = plan.as_ref().map(|p| p.payload_docs).unwrap_or(indexes.len());
        context.adaptive = plan.as_ref().map(|p| p.adaptive).unwrap_or(false);
        context.forced = plan.as_ref().map(|p| p.forced).unwrap_or(false);
        let Some(plan) = plan else { return self.load_packed_docs(indexes).await };
        let mut docs = self.load_doc_pages(selected, &plan, &pages, false).await?;
        #[cfg(feature = "spatial-pages")]
        if physical.is_some() {
            for (doc, id) in docs.iter_mut().zip(indexes) {
                doc["index"] = num(f64::from(*id));
            }
        }
        let extras = self.manifest_at(&["docs", "extras"]);
        if extras.is_null() {
            return Ok(docs);
        }
        let preview = context.preview.unwrap_or_else(|| self.options.raw["preview"] == Value::Bool(true));
        let mut ordinals = Vec::new();
        let mut slots = Vec::new();
        for (slot, doc) in docs.iter_mut().enumerate() {
            let Some(value) = doc.as_object_mut().and_then(|row| row.remove("_extra")) else { continue };
            if value.is_null() {
                continue;
            }
            let ordinal = value
                .as_f64()
                .filter(|n| {
                    *n >= 0.0 && n.fract() == 0.0 && *n <= i32::MAX as f64 && *n < extras["total"].as_f64().unwrap_or(f64::INFINITY)
                })
                .ok_or_else(|| Error::new("Invalid Rangefind extra ordinal."))?;
            if preview {
                doc["detailsPending"] = Value::Bool(true);
            } else {
                ordinals.push(ordinal as i32);
                slots.push(slot);
            }
        }
        if !ordinals.is_empty() {
            let plan = self
                .doc_page_plan(&ordinals, context, &extras, true)?
                .ok_or_else(|| Error::new("Rangefind index is missing extra page pointers."))?;
            let payloads = self.load_doc_pages(&ordinals, &plan, &extras, true).await?;
            for (slot, mut payload) in slots.into_iter().zip(payloads) {
                for field in ["details", "geometry"] {
                    if !payload[field].is_null() {
                        docs[slot][field] = payload[field].take();
                    }
                }
            }
        }
        Ok(docs)
    }

    pub async fn rows_to_results(&self, rows: &[Row], context: &mut ResultContext) -> Result<Vec<Value>> {
        let indexes: Vec<i32> = rows.iter().map(|(doc, _)| *doc).collect();
        let docs = self.load_docs(&indexes, context).await?;
        Ok(docs.into_iter().zip(rows).map(|(doc, (index, score))| result_object(doc, *score, *index)).collect())
    }

    pub async fn rows_to_search_results(&self, rows: &[Row], context: &mut ResultContext, include_results: bool) -> Result<Vec<Value>> {
        if !include_results {
            context.lane = "skipped".into();
            context.pages = 0;
            context.rows = rows.len();
            context.overfetch_docs = 0;
            context.adaptive = false;
            context.forced = false;
            return Ok(rows.iter().map(|(index, score)| json!({ "index": index, "score": num(*score) })).collect());
        }
        self.rows_to_results(rows, context).await
    }
}

pub fn result_object(doc: Value, score: f64, index: i32) -> Value {
    let mut map = match doc {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    map.insert("score".into(), num(score));
    map.insert("index".into(), Value::from(index));
    Value::Object(map)
}

pub fn string_table(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|item| match item {
                    Value::String(text) => text.clone(),
                    other => other.get("file").and_then(Value::as_str).unwrap_or("").to_string(),
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
#[test]
fn selective_doc_page_decode_caches_raw_bytes_for_warm_reuse() {
    use std::cell::Cell;
    use crate::codec::doc_pages::encode_doc_page_v4;
    use crate::transport::{FetchRequest, FetchResponse, Transport};
    use crate::util::bytes::Bytes;

    struct CountingTransport {
        files: std::collections::HashMap<String, Vec<u8>>,
        fetches: Cell<usize>,
    }

    impl Transport for CountingTransport {
        fn fetch(&self, request: FetchRequest) -> crate::rt::Promise<FetchResponse> {
            self.fetches.set(self.fetches.get() + 1);
            let data = self.files.get(&request.url).cloned();
            let resp = match data {
                None => FetchResponse::Missing,
                Some(data) if request.ranges.is_empty() => FetchResponse::Ok(vec![Bytes::new(data)]),
                Some(data) => FetchResponse::Ok(
                    request
                        .ranges
                        .iter()
                        .map(|r| {
                            let s = (r.offset as usize).min(data.len());
                            let e = (s + r.length as usize).min(data.len());
                            Bytes::new(data[s..e].to_vec())
                        })
                        .collect(),
                ),
            };
            crate::rt::Promise::resolved(resp)
        }
    }

    let fields = vec!["title".to_string()];
    let docs: Vec<Value> = (0..32).map(|i| json!({ "title": format!("Item {i}") })).collect();
    let raw_page = encode_doc_page_v4(&docs, &fields).unwrap();
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut encoder, &raw_page).unwrap();
    let gz_page = encoder.finish().unwrap();

    // Pointer record: 1-byte pack_index=0, 4-byte offset=0, 4-byte length, 4-byte logical_length, 32-byte sha256.
    let mut ptr_file = Vec::new();
    ptr_file.push(0u8);
    ptr_file.extend_from_slice(&0u32.to_le_bytes());
    ptr_file.extend_from_slice(&(gz_page.len() as u32).to_le_bytes());
    ptr_file.extend_from_slice(&(raw_page.len() as u32).to_le_bytes());
    ptr_file.extend_from_slice(&[0u8; 32]);

    let mut term_dir = Vec::new();
    term_dir.extend_from_slice(b"RFDR0001");

    let manifest = json!({
        "version": 1,
        "engine": "rangefind",
        "total": 32,
        "stats": { "base_shard_depth": 1, "max_shard_depth": 1 },
        "directory": { "root": "dir/root.bin.gz", "pages": "dir/pages", "pack_table": [] },
        "docs": {
            "pages": {
                "encoding": crate::codec::doc_pages::DOC_PAGE_V4_ENCODING,
                "page_size": 32,
                "fields": fields,
                "packs_path": "docs/page-packs/",
                "pointers": {
                    "file": "docs/pages.ptr",
                    "count": 1,
                    "dataOffset": 0,
                    "recordBytes": ptr_file.len(),
                    "pack_table": ["p0.bin"],
                    "widths": { "pack": 1, "offset": 4, "length": 4, "logicalLength": 4 },
                    "checksum_bytes": 0
                }
            }
        }
    });

    let mut files = std::collections::HashMap::new();
    files.insert("https://example.test/docs/pages.ptr".to_string(), ptr_file);
    files.insert("https://example.test/docs/page-packs/p0.bin".to_string(), gz_page);
    let transport = Rc::new(CountingTransport { files, fetches: Cell::new(0) });
    let io = Rc::new(super::io::Io::new(
        transport.clone(),
        super::options::EngineOptions::default().multi_range_requests,
        super::options::EngineOptions::default().multi_range_max_ranges,
        Rc::new(super::trace::Trace::default()),
    ));
    let engine = IndexEngine::new(manifest, "https://example.test/".to_string(), super::options::EngineOptions::default(), io, crate::rt::Runtime::new()).unwrap();

    crate::rt::Runtime::new()
        .block_on(async move {
            let mut ctx = ResultContext::new(false, PreferDocPages::Force);
            let first = engine.load_docs(&[3], &mut ctx).await?;
            assert_eq!(first[0]["title"], "Item 3");
            let fetches_after_cold = transport.fetches.get();
            assert!(fetches_after_cold >= 1);

            let second = engine.load_docs(&[17], &mut ctx).await?;
            assert_eq!(second[0]["title"], "Item 17");
            assert_eq!(
                transport.fetches.get(),
                fetches_after_cold,
                "second selective decode on same page must reuse cached raw page bytes with 0 extra fetches"
            );
            Ok(())
        })
        .unwrap();
}
