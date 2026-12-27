//! SIMD-accelerated vector & hybrid search (Rangefind 2.0):
//! - Zero-copy `Bytes` roots & cluster pages (`rfvecroot-v1`/`v2`)
//! - SQ4 / int8 + optional Hadamard rotation (`sign_flip_fwht`)
//! - Coalesced single-pack cluster+refine reads (cold queries in <= 3-5 RTTs!)
//! - `select_nth_unstable_by` / bounded selection (no full sorting!)
//! - In-scan `RoaringBitmap` filtering with dynamic cluster over-probing
//! - Configurable convex linear fusion (`alpha * norm_bm25 + (1-alpha) * cosine`)
//!   alongside configurable RRF (`hybrid.fusion`: `"rrf"` | `"linear"`)
//! - `PreferDocPages::Auto` hydration.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use roaring::RoaringBitmap;
use serde_json::{json, Map, Value};

use crate::error::{Error, Result};
use crate::highlight::{apply_highlights, highlight_term_set, HighlightOptions};
use crate::pointer::{group_ranges, Pointer};
use crate::rt::{join2, PromiseCache};
use crate::util::json::{num, num_or, string_or_empty, to_number, truthy, NULL};
use crate::vector::{
    apply_permutation, decode_vector_cluster_page_bytes, dot_f32_sq4_slice, dot_f32_sq6_slice, dot_int8, dot_int8_bytes,
    normalized_query_vector, parse_vector_root_bytes, sign_flip_fwht, VectorClusterPage, VectorEncoding, VectorRoot,
};

use super::docs::{PreferDocPages, ResultContext, Row};
use super::filters::Filters;
use super::index::IndexEngine;
use super::io::inflate_object;

const VECTOR_STATE_KEY: &str = "vector";

struct VectorState {
    roots: PromiseCache<String, Rc<VectorRoot>>,
    pages: PromiseCache<(String, usize), Rc<VectorClusterPage>>,
}

struct VectorFieldMeta {
    name: String,
    directory_file: String,
    pack_dir: String,
    refine_pack_dir: String,
}

struct VectorTopK {
    rows: Vec<Row>,
    stats: Map<String, Value>,
}

fn js_max(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() { f64::NAN } else { a.max(b) }
}

fn js_min(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() { f64::NAN } else { a.min(b) }
}

fn slice_end(end: f64, len: usize) -> usize {
    if end.is_nan() || end <= 0.0 {
        0
    } else if end >= len as f64 {
        len
    } else {
        end as usize
    }
}

fn str_field(value: &Value, key: &str) -> String {
    value.get(key).and_then(Value::as_str).unwrap_or("").to_string()
}

/// Select top-`limit` items descending by score (tie-break doc asc) in O(N) average
/// using `select_nth_unstable_by` instead of sorting the entire slice!
fn select_top_k<T>(items: &mut Vec<T>, limit: usize, cmp_desc: impl Fn(&T, &T) -> std::cmp::Ordering) {
    if limit == 0 {
        items.clear();
        return;
    }
    if items.len() > limit {
        items.select_nth_unstable_by(limit, &cmp_desc);
        items.truncate(limit);
    }
    items.sort_unstable_by(cmp_desc);
}

impl IndexEngine {
    fn vector_state(&self) -> Rc<VectorState> {
        if let Some(state) = self.extension::<VectorState>(VECTOR_STATE_KEY) {
            return state;
        }
        let budget = self.cache_budget();
        let state = Rc::new(VectorState {
            roots: PromiseCache::budgeted(budget, "vectorRoots"),
            pages: PromiseCache::budgeted(budget, "vectorClusterPages"),
        });
        self.set_extension(VECTOR_STATE_KEY, state.clone());
        state
    }

    fn vector_field_meta(&self, name: &Value) -> Result<VectorFieldMeta> {
        let fields = self.manifest_at(&["vectors", "fields"]);
        let field_map = fields.as_object().cloned().unwrap_or_default();
        if field_map.is_empty() {
            return Err(Error::new("Rangefind: this index has no vector fields (configure `vectors` at build time)."));
        }
        let requested = string_or_empty(name);
        let field = if truthy(name) {
            requested.clone()
        } else if field_map.len() == 1 {
            field_map.keys().next().cloned().unwrap_or_default()
        } else {
            String::new()
        };
        let meta = match field_map.get(&field) {
            Some(meta) if truthy(meta) => meta,
            _ => return Err(Error::new(format!("Rangefind: unknown vector field \"{requested}\"."))),
        };
        Ok(VectorFieldMeta {
            name: string_or_empty(meta.get("name").unwrap_or(&NULL)),
            directory_file: meta.get("directory").map(|d| str_field(d, "file")).unwrap_or_default(),
            pack_dir: string_or_empty(meta.get("pack_dir").unwrap_or(&NULL)),
            refine_pack_dir: string_or_empty(meta.get("refine_pack_dir").unwrap_or(&NULL)),
        })
    }

    async fn load_vector_root(&self, meta: &VectorFieldMeta) -> Result<Rc<VectorRoot>> {
        let state = self.vector_state();
        let url = self.url(&meta.directory_file);
        state
            .roots
            .get_or_load(meta.name.clone(), async {
                let bytes = self.io.fetch_gzip(&url).await?;
                Ok(Rc::new(parse_vector_root_bytes(bytes)?))
            })
            .await
    }

    /// IVF search with:
    /// - Optional in-scan `RoaringBitmap` filter (dynamically over-probes clusters
    ///   until `k` filtered matches are collected!)
    /// - Zero-copy coalesced cluster+refine read (`rfvecroot-v2` / `rfveccluster-v2`)
    /// - `select_nth_unstable_by` selection (no full sorting).
    async fn vector_top_k_filtered(&self, params: &Value, filter: Option<&RoaringBitmap>) -> Result<VectorTopK> {
        let meta = self.vector_field_meta(params.get("field").unwrap_or(&NULL))?;
        let root = self.load_vector_root(&meta).await?;
        let dims = root.dims;
        let mut normalized = normalized_query_vector(params.get("vector").unwrap_or(&NULL), dims)?;
        if root.hadamard_seed != 0 {
            sign_flip_fwht(&mut normalized, root.hadamard_seed);
        }
        let mut query = vec![0f32; dims];
        apply_permutation(&normalized, 0, &root.permutation, &mut query);

        let get = |key: &str| params.get(key).unwrap_or(&NULL);
        let k = js_max(1.0, js_min(200.0, num_or(get("k"), 10.0).floor()));
        let k_count = k as usize;
        let base_nprobe = js_max(1.0, js_min(root.cluster_count as f64, num_or(get("nprobe"), 8.0).floor())) as usize;
        let refine_factor = js_max(1.0, js_min(64.0, num_or(get("refineFactor"), 8.0).floor()));
        let refine = get("refine") != &Value::Bool(false);

        let stride = root.centroid_stride();
        let mut centroid_order: Vec<(usize, f64, f64)> = (0..root.cluster_count)
            .map(|c| {
                let score = match root.centroid_encoding() {
                    VectorEncoding::Int8 => {
                        dot_int8(&query, root.centroid_codes(), c * dims, dims, root.centroid_scales[c] as f64)
                    }
                    VectorEncoding::Sq4 => {
                        let start = c * stride;
                        let packed = &root.centroid_codes_bytes[start..start + stride];
                        dot_f32_sq4_slice(&query, packed, root.centroid_scales[c], root.centroid_mins[c]) as f64
                    }
                    VectorEncoding::Sq6 => {
                        let start = c * stride;
                        let packed = &root.centroid_codes_bytes[start..start + stride];
                        dot_f32_sq6_slice(&query, packed, root.centroid_scales[c], root.centroid_mins[c]) as f64
                    }
                };
                // Rank unnormalized `raw_mean` centroids by cosine (`score / ||mu||`)
                // while keeping the exact unnormalized `score` for unbiased residuals.
                let rank_score = if root.residual_codes {
                    let norm = root.centroid_norms.get(c).copied().unwrap_or(1.0) as f64;
                    if norm > 1e-9 { score / norm } else { score }
                } else {
                    score
                };
                (c, score, rank_score)
            })
            .collect();
        // Sort centroids descending by cosine rank score.
        centroid_order.sort_unstable_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal));

        let state = self.vector_state();
        let verify = self.verify_checksums;
        let pack_dir = meta.pack_dir.clone();
        let field_name = meta.name.clone();

        let mut probed_end = 0usize;
        let mut current_target = base_nprobe.min(centroid_order.len());
        let mut pages_fetched = 0usize;
        let mut scanned = 0usize;
        let mut candidates: Vec<(i32, u32, f64, Option<(usize, usize)>)> = Vec::new();
        let mut loaded_pages: Vec<Rc<VectorClusterPage>> = Vec::new();
        let mut seen_clusters = rustc_hash::FxHashSet::default();

        // Dynamic over-probe loop when an in-scan filter is active!
        loop {
            let mut items: Vec<((String, usize), Pointer)> = Vec::new();
            let mut batch_clusters: Vec<(usize, f64)> = Vec::new();
            for &(c, centroid_score, _) in &centroid_order[probed_end..current_target] {
                let Some(cluster) = root.clusters.get(c) else { continue };
                if !seen_clusters.insert(cluster.index) {
                    continue;
                }
                batch_clusters.push((cluster.index, centroid_score));
                items.push(((meta.name.clone(), cluster.index), cluster.pointer.clone()));
            }
            probed_end = current_target;
            if !items.is_empty() {
                let page_stats = self
                    .load_batch(
                        &state.pages,
                        items,
                        &self.options.range_plans.vector_cluster_pages,
                        |pack| self.url(&format!("{pack_dir}/{pack}")),
                        |key, pointer, slice| {
                            let label = format!("vector cluster page {}:{}", key.0, key.1);
                            let inflated = inflate_object(&slice, pointer, &label, verify)?;
                            Ok(Rc::new(decode_vector_cluster_page_bytes(inflated, Some(&field_name))?))
                        },
                    )
                    .await?;
                pages_fetched += page_stats.fetched;
                for (index, centroid_score) in batch_clusters {
                    let key = (meta.name.clone(), index);
                    let promise = state.pages.get(&key).ok_or_else(|| Error::new("vector cluster page missing"))?;
                    let page = promise.await?;
                    let p_slot = loaded_pages.len();
                    let p_stride = page.code_stride();
                    let has_inline = page.inline_refine_bytes.is_some();
                    for i in 0..page.count {
                        let doc_u = page.docs[i];
                        if let Some(bm) = filter {
                            if !bm.contains(doc_u) {
                                continue;
                            }
                        }
                        scanned += 1;
                        let raw_score = match page.encoding {
                            VectorEncoding::Int8 => {
                                dot_int8(&query, page.codes(), i * page.coarse_dims, page.coarse_dims, page.scales[i] as f64)
                            }
                            VectorEncoding::Sq4 => {
                                let start = i * p_stride;
                                let packed = &page.codes_bytes[start..start + p_stride];
                                dot_f32_sq4_slice(&query, packed, page.scales[i], page.mins[i]) as f64
                            }
                            VectorEncoding::Sq6 => {
                                let start = i * p_stride;
                                let packed = &page.codes_bytes[start..start + p_stride];
                                dot_f32_sq6_slice(&query, packed, page.scales[i], page.mins[i]) as f64
                            }
                        };
                        let score = if root.residual_codes { centroid_score + raw_score } else { raw_score };
                        candidates.push((doc_u as i32, page.ordinals[i], score, has_inline.then_some((p_slot, i))));
                    }
                    loaded_pages.push(page);
                }
            }
            if filter.is_none() || candidates.len() >= k_count || probed_end >= centroid_order.len() {
                break;
            }
            current_target = (current_target * 2).min(centroid_order.len());
        }

        let shortlist_end = slice_end(js_max(k, js_min(candidates.len() as f64, k * refine_factor)), candidates.len());
        select_top_k(&mut candidates, shortlist_end, |a, b| {
            b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0))
        });
        let k_final = slice_end(k, candidates.len());

        let mut refine_groups = 0usize;
        let rows: Vec<Row> = if !refine || candidates.is_empty() {
            candidates.iter().take(k_final).map(|&(doc, _, score, _)| (doc, score)).collect()
        } else {
            let mut scored: Vec<Row> = Vec::with_capacity(candidates.len());
            let mut external_refine: Vec<(Pointer, i32)> = Vec::new();
            let layout = &root.refine;
            for &(doc, ordinal, coarse_score, inline_loc) in &candidates {
                if let Some((p_slot, row_idx)) = inline_loc {
                    // Coalesced single-pack refine: ZERO extra HTTP requests!
                    if let Some((scale, refine_codes)) = loaded_pages[p_slot].inline_refine_row(row_idx) {
                        scored.push((doc, dot_int8(&query, refine_codes, 0, dims, scale as f64)));
                        continue;
                    }
                }
                if layout.rows_per_pack > 0 && !layout.packs.is_empty() {
                    let ord = ordinal as u64;
                    let pack = layout.packs.get((ord / layout.rows_per_pack) as usize).map(String::as_str).unwrap_or("");
                    external_refine.push((Pointer::new(pack, (ord % layout.rows_per_pack) * layout.row_bytes, layout.row_bytes), doc));
                } else {
                    scored.push((doc, coarse_score));
                }
            }
            if !external_refine.is_empty() {
                let groups = group_ranges(external_refine, &self.options.range_plans.vector_refine);
                refine_groups = groups.len();
                let ext_scored: RefCell<Vec<Row>> = RefCell::new(Vec::new());
                let refine_dir = meta.refine_pack_dir.clone();
                self.io
                    .read_range_groups(
                        groups,
                        |group| self.url(&format!("{refine_dir}/{}", group.pack)),
                        |group, buffer| {
                            let bytes: &[u8] = &buffer;
                            for (pointer, doc) in &group.items {
                                let at = (pointer.offset - group.start) as usize;
                                let scale_bytes = bytes.get(at..at + 4).ok_or_else(|| Error::new("Offset is outside the bounds of the DataView"))?;
                                let scale = f32::from_le_bytes([scale_bytes[0], scale_bytes[1], scale_bytes[2], scale_bytes[3]]);
                                ext_scored.borrow_mut().push((*doc, dot_int8_bytes(&query, bytes, at + 4, dims, scale as f64)));
                            }
                            Ok(())
                        },
                    )
                    .await?;
                scored.extend(ext_scored.into_inner());
            }
            select_top_k(&mut scored, k_final, |a, b| {
                b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then(a.0.cmp(&b.0))
            });
            scored
        };

        let mut stats = Map::new();
        stats.insert("vectorField".into(), json!(meta.name));
        stats.insert("vectorClusters".into(), json!(root.cluster_count));
        stats.insert("vectorClustersProbed".into(), json!(probed_end));
        stats.insert("vectorClusterPagesFetched".into(), json!(pages_fetched));
        stats.insert("vectorCandidatesScanned".into(), json!(scanned));
        stats.insert("vectorCandidatesRefined".into(), json!(if refine { candidates.len() } else { 0 }));
        stats.insert("vectorRefineFetchGroups".into(), json!(refine_groups));
        stats.insert("vectorCoalescedRefine".into(), json!(root.coalesced_refine));
        stats.insert("vectorInScanFiltered".into(), json!(filter.is_some()));
        Ok(VectorTopK { rows, stats })
    }

    async fn vector_top_k(&self, params: &Value) -> Result<VectorTopK> {
        self.vector_top_k_filtered(params, None).await
    }

    async fn execute_vector_search(&self, params: &Value) -> Result<Value> {
        let VectorTopK { rows, mut stats } = self.vector_top_k(params).await?;
        let results: Vec<Value> = if params.get("includeResults") == Some(&Value::Bool(false)) {
            rows.iter().map(|(index, score)| json!({ "index": index, "score": num(*score) })).collect()
        } else {
            let mut context = ResultContext::new(false, PreferDocPages::Auto);
            self.rows_to_results(&rows, &mut context).await?
        };
        stats.insert("exact".into(), json!(false));
        stats.insert("approximate".into(), json!(true));
        Ok(json!({
            "total": rows.len(),
            "results": results,
            "stats": Value::Object(stats)
        }))
    }

    /// Hybrid text + vector search with in-scan Roaring filtering and
    /// configurable RRF or convex linear fusion (`alpha * norm_bm25 + (1 - alpha) * cosine`).
    pub(crate) async fn execute_hybrid_search(&self, params: &Value) -> Result<Value> {
        let get = |key: &str| params.get(key).unwrap_or(&NULL);
        let size = super::search::request_size(params.get("size"), self.options.max_page_size);
        let page = super::search::request_page(params.get("page"));
        let pool_size = (size * 3).max(100.min(size * 5));
        let hybrid = get("hybrid");
        let fusion_mode = hybrid.get("fusion").and_then(Value::as_str).unwrap_or("rrf");
        let rrf_k = js_max(1.0, num_or(hybrid.get("rrfK").unwrap_or(&NULL), 60.0).floor());
        let alpha = hybrid.get("alpha").and_then(Value::as_f64).unwrap_or(0.5).clamp(0.0, 1.0);
        let q = string_or_empty(get("q")).trim().to_string();
        let filters = Filters::from_json(get("filters"));
        let has_filters = filters.has_filters();

        // Pre-load filter bitmap store so vector search performs in-scan filtering!
        let (doc_plan, roaring_filter) = if has_filters {
            self.ensure_facet_dictionaries(&filters.facet_fields()).await?;
            let plan = self.make_doc_filter_plan(&filters)?;
            if plan.impossible {
                return Ok(json!({
                    "total": 0, "results": [], "page": num(page), "size": size, "approximate": false,
                    "stats": { "hybrid": true, "emptyFilter": true }
                }));
            }
            let bs = self.filter_bitmap_store_for_plan(&plan).await?;
            let rb = bs.as_ref().and_then(|s| s.to_roaring_intersection());
            (Some(plan), rb)
        } else {
            (None, None)
        };

        let mut text_params = params.clone();
        if let Some(map) = text_params.as_object_mut() {
            map.remove("vector");
            map.remove("hybrid");
            map.remove("highlight");
            map.insert("includeResults".into(), json!(false));
            map.insert("size".into(), json!(pool_size));
            map.insert("page".into(), json!(1));
        }
        let mut vector_params = match hybrid {
            Value::Object(map) => map.clone(),
            _ => Map::new(),
        };
        vector_params.insert("field".into(), get("vectorField").clone());
        vector_params.insert("vector".into(), get("vector").clone());
        vector_params.insert("k".into(), json!(pool_size));
        let vector_params = Value::Object(vector_params);

        let text_future = async {
            if q.is_empty() {
                Ok(None)
            } else {
                let search: std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value>> + '_>> = Box::pin(self.execute_search(&text_params));
                search.await.map(Some)
            }
        };
        let (text_response, vector_response) = join2(text_future, self.vector_top_k_filtered(&vector_params, roaring_filter.as_ref())).await;
        let text_response: Option<Value> = text_response?;
        let VectorTopK { rows: mut vector_rows, stats: vector_stats } = vector_response?;

        // Finish filtering any residual numeric/uncovered clauses not covered by Roaring.
        if let Some(plan) = &doc_plan {
            if !vector_rows.is_empty() {
                let docs: Vec<i32> = vector_rows.iter().map(|(doc, _)| *doc).collect();
                let store = self.value_store_for_filter_plan(plan, &docs, &[]).await?;
                vector_rows.retain(|(doc, _)| self.passes_filter_plan(*doc, store.as_ref(), plan, None));
            }
        }

        let offset = super::text::page_offset(page, size);
        if q.is_empty() {
            let rows: Vec<Row> = super::text::page_slice(&vector_rows, offset, size);
            let mut context = ResultContext::new(false, PreferDocPages::Auto);
            let results = self.rows_to_results(&rows, &mut context).await?;
            let mut stats = vector_stats;
            stats.insert("exact".into(), json!(false));
            return Ok(json!({
                "total": vector_rows.len(),
                "results": results,
                "page": num(page),
                "size": size,
                "approximate": true,
                "stats": Value::Object(stats)
            }));
        }

        struct Fused {
            doc: i32,
            score: f64,
            lanes: Map<String, Value>,
        }
        let mut fused: Vec<Fused> = Vec::new();
        let mut positions: HashMap<i32, usize> = HashMap::new();
        let text_results: Vec<Value> =
            text_response.as_ref().and_then(|r| r.get("results")).and_then(Value::as_array).cloned().unwrap_or_default();

        if fusion_mode == "linear" {
            let text_pairs: Vec<(i32, f64)> = text_results
                .iter()
                .map(|item| (to_number(item.get("index").unwrap_or(&NULL)) as i32, to_number(item.get("score").unwrap_or(&NULL))))
                .collect();
            let norm = |items: &[(i32, f64)]| -> (f64, f64) {
                let mut min = f64::INFINITY;
                let mut max = f64::NEG_INFINITY;
                for &(_, s) in items {
                    if s.is_finite() {
                        min = min.min(s);
                        max = max.max(s);
                    }
                }
                (min, max)
            };
            let (tmin, tmax) = norm(&text_pairs);
            let (vmin, vmax) = norm(&vector_rows);
            let scale_score = |s: f64, lo: f64, hi: f64| -> f64 {
                if !s.is_finite() || !lo.is_finite() { 0.0 }
                else if (hi - lo).abs() <= f64::EPSILON { 1.0 }
                else { (s - lo) / (hi - lo) }
            };
            for (rank, (doc, s)) in text_pairs.into_iter().enumerate() {
                let ns = scale_score(s, tmin, tmax);
                let at = *positions.entry(doc).or_insert_with(|| {
                    fused.push(Fused { doc, score: 0.0, lanes: Map::new() });
                    fused.len() - 1
                });
                fused[at].score += alpha * ns;
                fused[at].lanes.insert("text".into(), json!(rank + 1));
            }
            for (rank, &(doc, s)) in vector_rows.iter().enumerate() {
                let ns = scale_score(s, vmin, vmax);
                let at = *positions.entry(doc).or_insert_with(|| {
                    fused.push(Fused { doc, score: 0.0, lanes: Map::new() });
                    fused.len() - 1
                });
                fused[at].score += (1.0 - alpha) * ns;
                fused[at].lanes.insert("vector".into(), json!(rank + 1));
            }
        } else {
            let mut add_ranked = |list: Vec<i32>, key: &str| {
                for (rank, doc) in list.into_iter().enumerate() {
                    let at = *positions.entry(doc).or_insert_with(|| {
                        fused.push(Fused { doc, score: 0.0, lanes: Map::new() });
                        fused.len() - 1
                    });
                    let entry = &mut fused[at];
                    entry.score += 1.0 / (rrf_k + rank as f64 + 1.0);
                    entry.lanes.insert(key.to_string(), json!(rank + 1));
                }
            };
            add_ranked(text_results.iter().map(|item| to_number(item.get("index").unwrap_or(&NULL)) as i32).collect(), "text");
            add_ranked(vector_rows.iter().map(|(doc, _)| *doc).collect(), "vector");
        }

        let mut ranked: Vec<usize> = (0..fused.len()).collect();
        ranked.sort_unstable_by(|&a, &b| match fused[b].score.partial_cmp(&fused[a].score) {
            Some(std::cmp::Ordering::Equal) | None => fused[a].doc.cmp(&fused[b].doc),
            Some(order) => order,
        });
        let rows: Vec<Row> = super::text::page_slice(&ranked, offset, size).iter().map(|&i| (fused[i].doc, fused[i].score)).collect();
        let mut context = ResultContext::new(true, PreferDocPages::Auto);
        let mut results = self.rows_to_results(&rows, &mut context).await?;
        for result in results.iter_mut() {
            let index = to_number(result.get("index").unwrap_or(&NULL)) as i32;
            if let Some(&at) = positions.get(&index) {
                if let Some(map) = result.as_object_mut() {
                    map.insert("hybrid".into(), Value::Object(fused[at].lanes.clone()));
                }
            }
        }
        let highlight = get("highlight");
        if truthy(highlight) && !results.is_empty() {
            let analyzer = &*self.analyzer;
            let corrected = text_response.as_ref().and_then(|r| r.get("correctedQuery")).and_then(Value::as_str).unwrap_or("");
            let term_set = highlight_term_set(&q, corrected, Some(analyzer));
            let fields = highlight
                .get("fields")
                .and_then(Value::as_array)
                .map(|items| items.iter().filter_map(Value::as_str).map(str::to_string).collect());
            let max_chars = highlight.get("maxChars").filter(|v| !v.is_null()).map(to_number);
            let options = HighlightOptions { fields, max_chars, analyzer: Some(analyzer) };
            apply_highlights(&mut results, &term_set, &options);
        }

        let mut stats = Map::new();
        stats.insert("hybrid".into(), json!(true));
        stats.insert("hybridFusion".into(), json!(fusion_mode));
        stats.insert("hybridPool".into(), json!(pool_size));
        stats.insert("hybridTextResults".into(), json!(text_results.len()));
        stats.insert("hybridVectorResults".into(), json!(vector_rows.len()));
        for (key, value) in vector_stats {
            stats.insert(key, value);
        }
        let planner_lane = text_response.as_ref().and_then(|r| r.get("stats")).and_then(|s| s.get("plannerLane")).cloned().unwrap_or(Value::Null);
        stats.insert("textLane".into(), if truthy(&planner_lane) { planner_lane } else { json!("text") });
        Ok(json!({
            "total": ranked.len(),
            "results": results,
            "page": num(page),
            "size": size,
            "approximate": true,
            "stats": Value::Object(stats)
        }))
    }

    pub(crate) async fn vector_search(&self, params: Value) -> Result<Value> {
        self.execute_vector_search(&params).await
    }
}
