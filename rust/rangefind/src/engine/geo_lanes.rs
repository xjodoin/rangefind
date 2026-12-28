//! Geo lanes from `src/runtime.js`: geo tree loading (`loadGeoTreeRoot`,
//! `loadPackedPages`, `loadGeoBranchPages`, `loadGeoLeafPages`), category
//! cell routing (`geoCellIndexForPlan`, `geoCellRoutedLeaves`,
//! `geoCellDirectoryEntries`, `loadGeoCellBlocks`), leaf traversal
//! (`geoLeafCandidate`, `geoCandidateLeafPages`, `geoRoutedLeafPages`), the
//! tree lanes (`runGeoBrowse` / `runGeoBrowseInner`: box/radius browse,
//! nearest-first with the early-stop proof, route sort), capsule hydration
//! (`rowsToGeoCapsuleResults`), text + geo doc sets
//! (`buildGeoDocSetIfCheap`, `estimateGeoFilterDocValueBytes`), text +
//! distance ordering (`runGeoTextNearestByDocValues` and the geo-sort branch
//! of `executeSearch`) and `attachGeoDistances`.

mod access;

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::rc::Rc;

use serde_json::{json, Map, Value};

use crate::error::{Error, Result};
use crate::geo::{
    box_contains_box_e7, box_intersects_e7, decode_geo_branch_page, decode_geo_cell_block, geo_cell_block,
    geo_cell_block_key, geo_cells_for_boxes, geo_cells_for_route, haversine_a_e7, haversine_a_to_meters, haversine_meters_e7, js_round, lat_to_e7_f64,
    lon_to_e7_f64, match_point_to_route, parse_geo_tree_root, point_to_box_distance_meters_e7, point_to_box_max_distance_meters_e7,
    radius_to_haversine_a, route_match_public, BlockFilter, BlockFilterSummary, FilterSummaries, GeoBox, GeoBranchEntry, GeoBranchPage, GeoCell,
    GeoCellBlock, GeoCellBlockKey, GeoLeafEntry, GeoTreeRoot, RouteMatch,
};
use crate::geo::tree::{decode_cached_leaf_bytes, CachedLeaf};
use crate::pointer::{Pointer, RangePlan};
use crate::rt::{join2, PromiseCache};
use crate::util::bytes::Bytes;
use crate::util::json::{num, to_number, truthy, NULL};

use super::docs::{result_object, PreferDocPages, ResultContext, Row};
use super::filters::{words_match, BitmapStore, BlockFilterPlan, DocFilterPlan, Filters, ValueStore};
use super::geo_plan::GeoPlan;
use super::index::{DirectoryState, IndexEngine};
use super::io::inflate_object;
use super::loaders::BatchStats;

const GEO_LEAF_PAGE_FIRST_BATCH_SIZE: usize = 4;
const GEO_TEXT_LEAF_PAGE_FIRST_BATCH_SIZE: usize = 16;
const GEO_TEXT_DOC_SET_HARD_CAP: u64 = 1_000_000;
const GEO_TEXT_NEAREST_POINT_BYTES_ESTIMATE: f64 = 16.0;
const GEO_TEXT_NEAREST_MIN_TRAVERSAL_BYTES: f64 = (1u64 << 20) as f64;
const GEO_TEXT_SORT_BUDGET_MESSAGE: &str =
    "Rangefind: text geo sort exceeds the geoTextSortMaxDf posting budget; narrow the query or rank by relevance with geo.boost.";

/// Per-engine geo caches (`geoTreeRootCache`, `geoBranchPageCache`,
/// `geoLeafPageCache`, `geoCellDirectoryCache`, `geoCellBlockCache`).
struct GeoState {
    access: PromiseCache<String, Bytes>,
    roots: PromiseCache<String, Rc<GeoTreeRoot>>,
    branches: PromiseCache<LeafKey, Rc<GeoBranchPage>>,
    leaves: PromiseCache<LeafKey, Rc<CachedLeaf>>,
    cell_directories: RefCell<HashMap<String, Rc<DirectoryState>>>,
    cell_blocks: PromiseCache<String, Rc<GeoCellBlock>>,
}

/// `geoTraversalTracking()`.
#[derive(Default, Clone, Copy)]
struct Tracking {
    candidate_leaves: usize,
    candidate_branches: usize,
    leaf_fetch: BatchStats,
    branch_fetch: BatchStats,
}

/// `geoLeafCandidate` result over a leaf or branch entry.
#[derive(Clone)]
struct Candidate<T> {
    item: T,
    min_dist: f64,
    geo_definite: bool,
}

/// `geoCellRoutedLeaves` result.
struct CellRouting {
    leaves: Vec<GeoLeafEntry>,
    ordinals_by_leaf: HashMap<usize, Vec<usize>>,
    facet: Option<String>,
    level: u32,
    cells: usize,
    blocks_wanted: usize,
    blocks_fetched: usize,
    block_fetch_groups: usize,
}

/// `geoCellIndexForPlan` result.
struct PlannedCellIndex {
    index: Value,
    selected: Vec<u32>,
    facet: Option<String>,
}

struct BestItem {
    doc: i32,
    /// Monotone ranking key: `haversine_a` for distance sort, `route_order` for route sort.
    dist: f64,
    route_match: Option<RouteMatch>,
    capsule: Option<(Rc<CachedLeaf>, usize)>,
}

impl PartialEq for BestItem {
    fn eq(&self, other: &Self) -> bool {
        self.dist == other.dist && self.doc == other.doc
    }
}
impl Eq for BestItem {}
impl PartialOrd for BestItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for BestItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.dist.total_cmp(&other.dist).then_with(|| self.doc.cmp(&other.doc))
    }
}

/// Min-heap wrapper for `LeafStream::best_step`.
struct MinLeafCandidate(Candidate<GeoLeafEntry>);
impl PartialEq for MinLeafCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.0.min_dist == other.0.min_dist && self.0.item.index == other.0.item.index
    }
}
impl Eq for MinLeafCandidate {}
impl PartialOrd for MinLeafCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MinLeafCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        other.0.min_dist.total_cmp(&self.0.min_dist).then_with(|| other.0.item.index.cmp(&self.0.item.index))
    }
}

/// Payload stats from `rowsToGeoCapsuleResults` / `rowsToResults`.
struct PayloadStats {
    lane: Option<String>,
    pages: usize,
    overfetch_docs: usize,
    capsule_hits: Option<usize>,
    capsule_misses: Option<usize>,
}

impl PayloadStats {
    fn from_context(context: &ResultContext) -> Self {
        PayloadStats {
            lane: if context.lane.is_empty() { None } else { Some(context.lane.clone()) },
            pages: context.pages,
            overfetch_docs: context.overfetch_docs,
            capsule_hits: None,
            capsule_misses: None,
        }
    }

    fn write(&self, stats: &mut Map<String, Value>) {
        stats.insert("docPayloadLane".into(), self.lane.clone().map(Value::from).unwrap_or(Value::Null));
        stats.insert("docPayloadPages".into(), json!(self.pages));
        stats.insert("docPayloadOverfetchDocs".into(), json!(self.overfetch_docs));
    }
}

fn round_tenth(value: f64) -> f64 {
    js_round(value * 10.0) / 10.0
}

/// `roundedDistanceMeters`.
fn rounded_distance_meters(distance: f64) -> Value {
    num(round_tenth(distance))
}

/// Dense integer-indexed mapping from `BlockFilter` summary positions to
/// plan clause indices (eliminates repeated string lookups in inner loops).
enum FilterSlot {
    Facet(usize),
    Number(usize),
    Boolean(usize),
}

struct GeoBlockFilterIds {
    slots: Vec<(usize, FilterSlot)>,
}

impl GeoBlockFilterIds {
    fn build(block_filters: &[BlockFilter], plan: &BlockFilterPlan) -> Self {
        let mut slots = Vec::new();
        for (pos, bf) in block_filters.iter().enumerate() {
            if let Some(i) = plan.facets.iter().position(|(name, _)| name == &bf.name) {
                slots.push((pos, FilterSlot::Facet(i)));
            } else if let Some(i) = plan.numbers.iter().position(|(name, _)| name == &bf.name) {
                slots.push((pos, FilterSlot::Number(i)));
            } else if let Some(i) = plan.booleans.iter().position(|(name, _)| name == &bf.name) {
                slots.push((pos, FilterSlot::Boolean(i)));
            }
        }
        GeoBlockFilterIds { slots }
    }
}

/// `blockMayPass` over a geo leaf/branch filter summary using dense slot IDs.
fn geo_block_may_pass(filters: &FilterSummaries, plan: &BlockFilterPlan, ids: Option<&GeoBlockFilterIds>) -> bool {
    if !plan.active {
        return true;
    }
    if let Some(ids) = ids {
        for &(pos, ref slot) in &ids.slots {
            let Some((_, summary)) = filters.get(pos) else { continue };
            match *slot {
                FilterSlot::Facet(i) => {
                    let selected = &plan.facets[i].1;
                    if selected.is_empty() {
                        continue;
                    }
                    let words: &[u64] = match summary {
                        BlockFilterSummary::Facet { words } => words,
                        _ => &[],
                    };
                    if !words_match(words, selected) {
                        return false;
                    }
                }
                FilterSlot::Number(i) => {
                    let range = &plan.numbers[i].1;
                    let (min, max) = match summary {
                        BlockFilterSummary::Number { min: Some(min), max: Some(max) } => (*min, *max),
                        BlockFilterSummary::Range { min, max } => (*min as f64, *max as f64),
                        _ => continue,
                    };
                    if range.min.map(|v| max < v).unwrap_or(false) || range.max.map(|v| min > v).unwrap_or(false) {
                        return false;
                    }
                }
                FilterSlot::Boolean(i) => {
                    let code = plan.booleans[i].1 as f64;
                    let (min, max) = match summary {
                        BlockFilterSummary::Number { min: Some(min), max: Some(max) } => (*min, *max),
                        BlockFilterSummary::Range { min, max } => (*min as f64, *max as f64),
                        _ => continue,
                    };
                    if max == 0.0 || max.is_nan() {
                        continue;
                    }
                    if max < code || min > code {
                        return false;
                    }
                }
            }
        }
        return true;
    }
    let get = |field: &str| filters.iter().find(|(name, _)| name == field).map(|(_, summary)| summary);
    for (field, selected) in &plan.facets {
        if let Some(summary) = get(field) {
            let words: &[u64] = match summary {
                BlockFilterSummary::Facet { words } => words,
                _ => &[],
            };
            if !selected.is_empty() && !words_match(words, selected) {
                return false;
            }
        }
    }
    for (field, range) in &plan.numbers {
        let (min, max) = match get(field) {
            Some(BlockFilterSummary::Number { min: Some(min), max: Some(max) }) => (*min, *max),
            Some(BlockFilterSummary::Range { min, max }) => (*min as f64, *max as f64),
            _ => continue,
        };
        if range.min.map(|v| max < v).unwrap_or(false) || range.max.map(|v| min > v).unwrap_or(false) {
            return false;
        }
    }
    for (field, code) in &plan.booleans {
        let code = *code as f64;
        let (min, max) = match get(field) {
            Some(BlockFilterSummary::Number { min: Some(min), max: Some(max) }) => (*min, *max),
            Some(BlockFilterSummary::Range { min, max }) => (*min as f64, *max as f64),
            _ => continue,
        };
        if max == 0.0 || max.is_nan() {
            continue;
        }
        if max < code || min > code {
            return false;
        }
    }
    true
}

/// `geoLeafCandidate` over a bbox + filter summary: `(minDist, geoDefinite)`.
fn geo_candidate(
    geo: &GeoPlan,
    bbox: &GeoBox,
    filters: Option<&FilterSummaries>,
    plan: Option<&BlockFilterPlan>,
    ids: Option<&GeoBlockFilterIds>,
) -> Option<(f64, bool)> {
    if let (Some(plan), Some(filters)) = (plan, filters) {
        if !geo_block_may_pass(filters, plan, ids) {
            return None;
        }
    }
    let near = geo.near;
    if let Some(near) = near {
        if let Some(radius) = near.radius_meters {
            let min_dist = point_to_box_distance_meters_e7(near.lat_e7, near.lon_e7, bbox);
            if min_dist > radius {
                return None;
            }
            return Some((min_dist, point_to_box_max_distance_meters_e7(near.lat_e7, near.lon_e7, bbox) <= radius));
        }
    }
    let min_dist = near.map(|n| point_to_box_distance_meters_e7(n.lat_e7, n.lon_e7, bbox)).unwrap_or(0.0);
    if !geo.boxes.is_empty() {
        if !geo.boxes.iter().any(|b| box_intersects_e7(b, bbox)) {
            return None;
        }
        // Route boxes are only a conservative prune.
        let definite = geo.route.is_none() && geo.boxes.iter().any(|b| box_contains_box_e7(b, bbox));
        return Some((min_dist, definite));
    }
    Some((min_dist, true))
}

fn leaf_candidate(geo: &GeoPlan, leaf: &GeoLeafEntry, plan: Option<&BlockFilterPlan>, ids: Option<&GeoBlockFilterIds>) -> Option<Candidate<GeoLeafEntry>> {
    geo_candidate(geo, &leaf.bbox, leaf.filters.as_ref(), plan, ids).map(|(min_dist, geo_definite)| Candidate { item: leaf.clone(), min_dist, geo_definite })
}

fn branch_candidate(geo: &GeoPlan, branch: &GeoBranchEntry, plan: Option<&BlockFilterPlan>, ids: Option<&GeoBlockFilterIds>) -> Option<Candidate<GeoBranchEntry>> {
    geo_candidate(geo, &branch.bbox, branch.filters.as_ref(), plan, ids)
        .map(|(min_dist, geo_definite)| Candidate { item: branch.clone(), min_dist, geo_definite })
}

fn sort_by_distance<T>(items: &mut [Candidate<T>], index: impl Fn(&T) -> usize) {
    items.sort_by(|a, b| a.min_dist.partial_cmp(&b.min_dist).unwrap_or(Ordering::Equal).then(index(&a.item).cmp(&index(&b.item))));
}

fn merge_value_stores(primary: Option<ValueStore>, bitmaps: Option<Rc<BitmapStore>>) -> Option<ValueStore> {
    match (primary, bitmaps) {
        (primary, None) => primary,
        (None, Some(bitmaps)) => Some(ValueStore { bitmaps: Some(bitmaps), ..Default::default() }),
        (Some(mut primary), Some(bitmaps)) => {
            primary.bitmaps = Some(bitmaps);
            Some(primary)
        }
    }
}

/// Fields of the doc filter plan the bitmap store does not cover.
fn residual_filter_fields(plan: Option<&DocFilterPlan>, bitmaps: Option<&BitmapStore>) -> Vec<String> {
    let Some(plan) = plan.filter(|p| p.active) else { return Vec::new() };
    let mut out: Vec<String> = Vec::new();
    for field in IndexEngine::filter_plan_fields(Some(plan)) {
        if !out.contains(&field) {
            out.push(field);
        }
    }
    out.retain(|field| !bitmaps.map(|b| b.covered.contains(field)).unwrap_or(false));
    out
}

/// `routeMatchPublic` as the JSON object the runtime attaches.
fn route_match_json(found: &RouteMatch) -> Option<Value> {
    let public = route_match_public(Some(found))?;
    Some(json!({
        "distanceMeters": num(public.distance_meters),
        "progressMeters": num(public.progress_meters),
        "progressRatio": num(public.progress_ratio),
        "segmentIndex": public.segment_index,
        "segmentProgress": num(public.segment_progress),
        "bearingDegrees": num(public.bearing_degrees),
        "rejoinPoint": { "lat": num(public.rejoin_point.lat), "lon": num(public.rejoin_point.lon) }
    }))
}

/// Copy `routeMatch` and its flattened fields onto a result object.
fn attach_route_fields(result: &mut Map<String, Value>, public: Value, rank: Option<f64>) {
    result.insert("routeMatch".into(), public.clone());
    if let Some(rank) = rank {
        result.insert("routeRank".into(), num(round_tenth(rank)));
    }
    for (key, source) in [
        ("routeDistanceMeters", "distanceMeters"),
        ("routeProgressMeters", "progressMeters"),
        ("routeProgressRatio", "progressRatio"),
        ("routeBearingDegrees", "bearingDegrees"),
        ("rejoinPoint", "rejoinPoint"),
    ] {
        result.insert(key.into(), public.get(source).cloned().unwrap_or(Value::Null));
    }
}

/// JS `Number(value)` for a property that may be absent (`undefined` → NaN).
fn number_of_property(object: &Map<String, Value>, key: &str) -> f64 {
    match object.get(key) {
        None => f64::NAN,
        Some(value) => to_number(value),
    }
}

/// Dedupe `(key, pointer)` entries keeping first-occurrence order.
fn unique_entries<K: Eq + std::hash::Hash + Clone>(entries: Vec<(K, Pointer)>) -> Vec<(K, Pointer)> {
    let mut seen = HashSet::new();
    entries.into_iter().filter(|(key, _)| seen.insert(key.clone())).collect()
}

/// Lazily streams `(candidate, leafPage)` pairs: the Rust shape of the
/// `geoCandidateLeafPages` / `geoRoutedLeafPages` async generators.
struct LeafStream<'a> {
    engine: &'a IndexEngine,
    geo: &'a GeoPlan,
    root: Rc<GeoTreeRoot>,
    distance_sorted: bool,
    block_plan: Option<&'a BlockFilterPlan>,
    filter_ids: Option<&'a GeoBlockFilterIds>,
    first_batch: usize,
    max_batch: usize,
    tracking: Tracking,
    queue: VecDeque<Candidate<GeoLeafEntry>>,
    batch_size: usize,
    ready: VecDeque<(Candidate<GeoLeafEntry>, Rc<CachedLeaf>)>,
    allowed: Option<&'a BTreeMap<usize, Vec<usize>>>,
    mode: StreamMode,
}

enum StreamMode {
    /// Only the queued leaf candidates remain.
    Leaves,
    /// Two-level tree, index order: branch batches of 1, 2, 4, 8.
    Branches { branches: Vec<Candidate<GeoBranchEntry>>, position: usize, batch: usize, loaded: VecDeque<Rc<GeoBranchPage>> },
    /// Two-level tree, best-first merge across branches using a min-heap.
    Best { branches: Vec<Candidate<GeoBranchEntry>>, next: usize, pool: BinaryHeap<MinLeafCandidate> },
}

impl<'a> LeafStream<'a> {
    fn leaf_candidates(&mut self, leaves: &[GeoLeafEntry]) -> Vec<Candidate<GeoLeafEntry>> {
        let mut out: Vec<Candidate<GeoLeafEntry>> = leaves.iter()
            .filter(|leaf| self.allowed.is_none_or(|a| a.contains_key(&leaf.index)))
            .filter_map(|leaf| leaf_candidate(self.geo, leaf, self.block_plan, self.filter_ids)).collect();
        self.tracking.candidate_leaves += out.len();
        if self.distance_sorted {
            sort_by_distance(&mut out, |leaf| leaf.index);
        }
        out
    }

    /// `geoCandidateLeafPages(geoPlan, root, distanceSorted, tracking, blockFilterPlan, firstBatchHint)`.
    #[allow(clippy::too_many_arguments)]
    fn tree(
        engine: &'a IndexEngine,
        geo: &'a GeoPlan,
        root: Rc<GeoTreeRoot>,
        distance_sorted: bool,
        tracking: Tracking,
        block_plan: Option<&'a BlockFilterPlan>,
        filter_ids: Option<&'a GeoBlockFilterIds>,
        first_batch_hint: usize,
        allowed: Option<&'a BTreeMap<usize, Vec<usize>>>,
    ) -> Self {
        let max_batch = engine.options.geo_leaf_page_batch_size;
        let first_batch = GEO_LEAF_PAGE_FIRST_BATCH_SIZE.max(first_batch_hint).min(max_batch);
        let mut stream = LeafStream {
            engine,
            geo,
            root: root.clone(),
            distance_sorted,
            block_plan,
            filter_ids,
            first_batch,
            max_batch,
            tracking,
            queue: VecDeque::new(),
            batch_size: first_batch,
            ready: VecDeque::new(),
            allowed,
            mode: StreamMode::Leaves,
        };
        if root.levels == 1 {
            let leaves = root.leaves.as_deref().unwrap_or(&[]);
            stream.queue = stream.leaf_candidates(leaves).into();
            return stream;
        }
        let mut branches: Vec<Candidate<GeoBranchEntry>> =
            root.branches.as_deref().unwrap_or(&[]).iter()
                .filter_map(|branch| branch_candidate(geo, branch, block_plan, filter_ids))
                .filter(|c| allowed.is_none_or(|a| {
                    let start = c.item.first_leaf_index as usize;
                    a.range(start..start.saturating_add(c.item.leaf_count as usize)).next().is_some()
                })).collect();
        stream.tracking.candidate_branches = branches.len();
        if !distance_sorted {
            branches.sort_by_key(|item| item.item.index);
            stream.mode = StreamMode::Branches { branches, position: 0, batch: 1, loaded: VecDeque::new() };
        } else {
            sort_by_distance(&mut branches, |branch| branch.index);
            stream.mode = StreamMode::Best { branches, next: 0, pool: BinaryHeap::new() };
        }
        stream
    }

    /// `geoRoutedLeafPages(geoPlan, leaves, distanceSorted, tracking, blockFilterPlan, firstBatchHint)`.
    #[allow(clippy::too_many_arguments)]
    fn routed(
        engine: &'a IndexEngine,
        geo: &'a GeoPlan,
        root: Rc<GeoTreeRoot>,
        leaves: &[GeoLeafEntry],
        distance_sorted: bool,
        tracking: Tracking,
        block_plan: Option<&'a BlockFilterPlan>,
        filter_ids: Option<&'a GeoBlockFilterIds>,
        first_batch_hint: usize,
    ) -> Self {
        let max_batch = engine.options.geo_leaf_page_batch_size;
        let first_batch = GEO_LEAF_PAGE_FIRST_BATCH_SIZE.max(first_batch_hint).min(max_batch);
        let mut candidates: Vec<Candidate<GeoLeafEntry>> = leaves.iter().filter_map(|leaf| leaf_candidate(geo, leaf, block_plan, filter_ids)).collect();
        let mut tracking = tracking;
        tracking.candidate_leaves += candidates.len();
        if distance_sorted {
            sort_by_distance(&mut candidates, |leaf| leaf.index);
        } else {
            candidates.sort_by_key(|item| item.item.index);
        }
        LeafStream {
            engine,
            geo,
            root,
            distance_sorted,
            block_plan,
            filter_ids,
            first_batch,
            max_batch,
            tracking,
            queue: candidates.into(),
            batch_size: first_batch,
            ready: VecDeque::new(),
            allowed: None,
            mode: StreamMode::Leaves,
        }
    }

    async fn load_leaves(&mut self, batch: Vec<Candidate<GeoLeafEntry>>) -> Result<()> {
        let entries: Vec<&GeoLeafEntry> = batch.iter().map(|c| &c.item).collect();
        let pages = self.engine.load_geo_leaf_pages(&self.geo.field, &entries, &mut self.tracking.leaf_fetch).await?;
        let by_index: HashMap<usize, Rc<CachedLeaf>> = pages.into_iter().collect();
        for candidate in batch {
            let page = by_index.get(&candidate.item.index).cloned().ok_or_else(|| Error::new("Rangefind geo leaf page missing."))?;
            self.ready.push_back((candidate, page));
        }
        Ok(())
    }

    async fn next(&mut self, max_dist: f64) -> Result<Option<(Candidate<GeoLeafEntry>, Rc<CachedLeaf>)>> {
        loop {
            if let Some(item) = self.ready.pop_front() {
                return Ok(Some(item));
            }
            if !self.queue.is_empty() {
                let cutoff = self.distance_sorted && max_dist.is_finite();
                if cutoff && self.queue.front().is_some_and(|c| c.min_dist > max_dist) {
                    self.queue.clear();
                    if matches!(&self.mode, StreamMode::Leaves) {
                        return Ok(None);
                    }
                    continue;
                }
                let batch = drain_queue_within_cutoff(&mut self.queue, self.batch_size, cutoff.then_some(max_dist));
                self.batch_size = (self.batch_size * 2).min(self.max_batch);
                self.load_leaves(batch).await?;
                continue;
            }
            match &mut self.mode {
                StreamMode::Leaves => return Ok(None),
                StreamMode::Branches { branches, position, batch, loaded } => {
                    if let Some(page) = loaded.pop_front() {
                        let leaves = page.leaves.clone();
                        self.queue = self.leaf_candidates(&leaves).into();
                        self.batch_size = self.first_batch;
                        continue;
                    }
                    if *position >= branches.len() {
                        return Ok(None);
                    }
                    let end = (*position + *batch).min(branches.len());
                    let slice: Vec<GeoBranchEntry> = branches[*position..end].iter().map(|c| c.item.clone()).collect();
                    *batch = (*batch * 2).min(8);
                    *position = end;
                    let refs: Vec<&GeoBranchEntry> = slice.iter().collect();
                    let root = self.root.clone();
                    let mut stats = self.tracking.branch_fetch;
                    let pages = self.engine.load_geo_branch_pages(&self.geo.field, &root, &refs, &mut stats).await?;
                    self.tracking.branch_fetch = stats;
                    if let StreamMode::Branches { loaded, .. } = &mut self.mode {
                        loaded.extend(pages);
                    }
                }
                StreamMode::Best { .. } => {
                    self.best_step(max_dist).await?;
                    if self.ready.is_empty() {
                        if let StreamMode::Best { pool, branches, next } = &self.mode {
                            let cutoff = self.distance_sorted && max_dist.is_finite();
                            let no_more_pool = pool.is_empty() || (cutoff && pool.peek().is_some_and(|c| c.0.min_dist > max_dist));
                            let no_more_branches = *next >= branches.len() || (cutoff && branches[*next].min_dist > max_dist);
                            if no_more_pool && no_more_branches {
                                return Ok(None);
                            }
                        }
                    }
                }
            }
        }
    }

    /// One emission round of the best-first branch merge using a BinaryHeap (O(L log L)).
    async fn best_step(&mut self, max_dist: f64) -> Result<()> {
        let cutoff = self.distance_sorted && max_dist.is_finite();
        loop {
            let (should_open, branch) = match &self.mode {
                StreamMode::Best { branches, next, pool } => {
                    let top_dist = pool.peek().map(|c| c.0.min_dist);
                    let open = *next < branches.len()
                        && (!cutoff || branches[*next].min_dist <= max_dist)
                        && top_dist.is_none_or(|d| branches[*next].min_dist <= d);
                    (open, if open { Some(branches[*next].item.clone()) } else { None })
                }
                _ => return Ok(()),
            };
            if !should_open {
                break;
            }
            let branch = branch.expect("branch to open");
            let root = self.root.clone();
            let mut stats = self.tracking.branch_fetch;
            let pages = self.engine.load_geo_branch_pages(&self.geo.field, &root, &[&branch], &mut stats).await?;
            self.tracking.branch_fetch = stats;
            let leaves = pages.into_iter().next().map(|page| page.leaves.clone()).unwrap_or_default();
            let candidates = self.leaf_candidates(&leaves);
            if let StreamMode::Best { next, pool, .. } = &mut self.mode {
                for candidate in candidates {
                    pool.push(MinLeafCandidate(candidate));
                }
                *next += 1;
            }
        }
        let emit: Vec<Candidate<GeoLeafEntry>> = match &mut self.mode {
            StreamMode::Best { branches, next, pool } => {
                if pool.is_empty() {
                    return Ok(());
                }
                let mut limit = if *next < branches.len() { branches[*next].min_dist } else { f64::INFINITY };
                if cutoff {
                    limit = limit.min(max_dist);
                }
                let mut emit = Vec::new();
                while emit.len() < self.batch_size {
                    if pool.peek().is_some_and(|c| c.0.min_dist <= limit) {
                        emit.push(pool.pop().unwrap().0);
                    } else {
                        break;
                    }
                }
                emit
            }
            _ => return Ok(()),
        };
        if emit.is_empty() {
            return Ok(());
        }
        self.batch_size = (self.batch_size * 2).min(self.max_batch);
        self.load_leaves(emit).await
    }
}

impl IndexEngine {
    fn geo_state(&self) -> Rc<GeoState> {
        if let Some(state) = self.extension::<GeoState>("geo") {
            return state;
        }
        let budget = self.cache_budget();
        let state = Rc::new(GeoState {
            access: PromiseCache::budgeted(budget, "geoAccess"),
            roots: PromiseCache::budgeted(budget, "geoTreeRoots"),
            branches: PromiseCache::budgeted(budget, "geoBranchPages"),
            leaves: PromiseCache::budgeted(budget, "geoLeafPages"),
            cell_directories: RefCell::new(HashMap::new()),
            cell_blocks: PromiseCache::budgeted(budget, "geoCellBlocks"),
        });
        self.set_extension("geo", state.clone());
        state
    }

    fn geo_block_filters(&self) -> Vec<BlockFilter> {
        BlockFilter::list_from_manifest(&self.manifest_at(&["block_filters"]))
    }

    /// `loadGeoTreeRoot(field)`.
    pub(crate) async fn load_geo_tree_root(&self, field: &str) -> Result<Option<Rc<GeoTreeRoot>>> {
        let file = self.manifest_at(&["geo", "fields", field, "directory", "file"]);
        let Some(file) = file.as_str().filter(|f| !f.is_empty()).map(str::to_string) else { return Ok(None) };
        let state = self.geo_state();
        let filters = self.geo_block_filters();
        let root = state
            .roots
            .get_or_load(field.to_string(), async move {
                let bytes = self.fetch_gzip_path(&file).await?;
                Ok(Rc::new(parse_geo_tree_root(&bytes, &filters)?))
            })
            .await?;
        Ok(Some(root))
    }

    /// `loadPackedPages`: dedupe, batch-load uncached pages and return the
    /// decoded pages in first-occurrence order.
    #[allow(clippy::too_many_arguments)]
    async fn load_packed_pages<K, V, D>(
        &self,
        cache: &PromiseCache<K, V>,
        entries: Vec<(K, Pointer)>,
        plan: &RangePlan,
        pack_dir: &str,
        label: &str,
        decode: D,
        stats: &mut BatchStats,
    ) -> Result<Vec<(K, V)>>
    where
        K: Eq + std::hash::Hash + Clone + std::fmt::Display,
        V: Clone,
        D: Fn(Bytes) -> Result<V>,
    {
        let entries = unique_entries(entries);
        let keys: Vec<K> = entries.iter().map(|(key, _)| key.clone()).collect();
        let verify = self.verify_checksums;
        let batch = self
            .load_batch(cache, entries, plan, |pack| self.url(&format!("{pack_dir}/{pack}")), |key, pointer, slice| {
                let inflated = inflate_object(&slice, pointer, &format!("{label} {key}"), verify)?;
                decode(inflated)
            })
            .await?;
        stats.add(batch);
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            let promise = cache.get(&key).ok_or_else(|| Error::new(format!("Rangefind {label} {key} is missing.")))?;
            out.push((key, promise.await?));
        }
        Ok(out)
    }

    /// `loadGeoLeafPages(field, leaves, stats)`: pages keyed by leaf index.
    async fn load_geo_leaf_pages(&self, field: &str, leaves: &[&GeoLeafEntry], stats: &mut BatchStats) -> Result<Vec<(usize, Rc<CachedLeaf>)>> {
        let state = self.geo_state();
        let entries: Vec<(LeafKey, Pointer)> = leaves.iter().map(|leaf| (LeafKey(field.to_string(), leaf.index), leaf.pointer.clone())).collect();
        let name = field.to_string();
        let pages = self
            .load_packed_pages(
                &state.leaves,
                entries,
                &self.options.range_plans.geo_leaf_pages,
                "geo/point-packs",
                "geo leaf page",
                |inflated| Ok(Rc::new(decode_cached_leaf_bytes(inflated, Some(&name))?)),
                stats,
            )
            .await?;
        Ok(pages.into_iter().map(|(key, page)| (key.1, page)).collect())
    }

    /// `loadGeoBranchPages(field, root, branches, stats)`.
    async fn load_geo_branch_pages(
        &self,
        field: &str,
        root: &GeoTreeRoot,
        branches: &[&GeoBranchEntry],
        stats: &mut BatchStats,
    ) -> Result<Vec<Rc<GeoBranchPage>>> {
        let state = self.geo_state();
        let entries: Vec<(LeafKey, Pointer)> = branches.iter().map(|branch| (LeafKey(field.to_string(), branch.index), branch.pointer.clone())).collect();
        let filters = self.geo_block_filters();
        let name = field.to_string();
        let pack_table = root.pack_table.clone();
        let pages = self
            .load_packed_pages(
                &state.branches,
                entries,
                &self.options.range_plans.geo_leaf_pages,
                "geo/point-packs",
                "geo branch page",
                |inflated| Ok(Rc::new(decode_geo_branch_page(&inflated, &pack_table, &filters, Some(&name))?)),
                stats,
            )
            .await?;
        Ok(pages.into_iter().map(|(_, page)| page).collect())
    }

    /// `geoCellDirectoryState(index)`.
    fn geo_cell_directory_state(&self, index: &Value) -> Option<Rc<DirectoryState>> {
        let directory = index.get("directory").unwrap_or(&NULL);
        let key = directory.get("root").and_then(Value::as_str).unwrap_or("");
        if key.is_empty() {
            return None;
        }
        let state = self.geo_state();
        if let Some(existing) = state.cell_directories.borrow().get(key) {
            return Some(existing.clone());
        }
        let created = DirectoryState::budgeted(directory, self.cache_budget(), "geoCellDirectoryPages").ok()?;
        state.cell_directories.borrow_mut().insert(key.to_string(), created.clone());
        Some(created)
    }

    /// `geoCellDirectoryEntries(index, keys)`: present keys, in key order.
    async fn geo_cell_directory_entries(&self, index: &Value, keys: &[String]) -> Result<Vec<(String, Pointer)>> {
        let Some(state) = self.geo_cell_directory_state(index) else { return Ok(Vec::new()) };
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let root = self.load_directory_root(&state).await?;
        let mut out = Vec::new();
        for key in keys {
            if let Some(pointer) = self.directory_entry_from_root(&state, &root, key).await? {
                out.push((key.clone(), pointer));
            }
        }
        Ok(out)
    }

    /// `loadGeoCellBlocks(index, entries, stats)`.
    async fn load_geo_cell_blocks(&self, index: &Value, entries: Vec<(String, Pointer)>, stats: &mut BatchStats) -> Result<Vec<(String, Rc<GeoCellBlock>)>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let state = self.geo_state();
        let pack_dir = match index.get("pack_dir").filter(|v| truthy(v)) {
            Some(value) => crate::util::json::string_or_empty(value),
            None => "geo/category-cells/packs".to_string(),
        };
        let pack_dir = pack_dir.trim_end_matches('/').to_string();
        self.load_packed_pages(
            &state.cell_blocks,
            entries,
            &self.options.range_plans.default,
            &pack_dir,
            "geo category cell block",
            |inflated| Ok(Rc::new(decode_geo_cell_block(&inflated)?)),
            stats,
        )
        .await
    }

    /// `geoCellIndexForPlan(geoPlan, filterPlan)`.
    fn geo_cell_index_for_plan(&self, geo: &GeoPlan, plan: Option<&DocFilterPlan>) -> Option<PlannedCellIndex> {
        if self.options.get("geoCellIndexes") == &Value::Bool(false) || geo.boxes.is_empty() {
            return None;
        }
        let levels = to_number(geo.meta.get("levels").filter(|v| truthy(v)).unwrap_or(&json!(0)));
        if !(levels > 1.0) {
            return None;
        }
        let indexes: Vec<Value> = geo.meta.get("category_cells").and_then(Value::as_array).cloned().unwrap_or_default();
        if geo.route.is_some() {
            let wildcard = indexes.iter().find(|index| {
                index.get("all_code").and_then(Value::as_f64).map(|n| n.is_finite() && n == n.trunc()).unwrap_or(false)
            });
            if let Some(wildcard) = wildcard {
                let code = wildcard["all_code"].as_f64().unwrap_or(0.0);
                return Some(PlannedCellIndex { index: wildcard.clone(), selected: vec![code as u32], facet: None });
            }
        }
        let plan = plan?;
        if plan.facets.is_empty() {
            return None;
        }
        for index in &indexes {
            let facet_name = index.get("facet").and_then(Value::as_str).unwrap_or("");
            let Some((_, codes)) = plan.facets.iter().find(|(field, _)| field == facet_name) else { continue };
            let mut selected: Vec<u32> = codes.iter().copied().collect();
            selected.sort_unstable();
            let indexed: HashSet<u64> =
                index.get("codes").and_then(Value::as_array).map(|items| items.iter().filter_map(Value::as_f64).map(|n| n as u64).collect()).unwrap_or_default();
            if !selected.is_empty() && selected.iter().all(|code| indexed.contains(&(*code as u64))) {
                return Some(PlannedCellIndex { index: index.clone(), selected, facet: Some(facet_name.to_string()) });
            }
        }
        None
    }

    /// `geoCellRoutedLeaves(geoPlan, rootPromise, filterPlan, tracking)`.
    async fn geo_cell_routed_leaves(&self, geo: &GeoPlan, plan: Option<&DocFilterPlan>, branch_stats: &mut BatchStats) -> Result<Option<CellRouting>> {
        let Some(planned) = self.geo_cell_index_for_plan(geo, plan) else { return Ok(None) };
        let PlannedCellIndex { index, selected, facet } = planned;
        let number = |key: &str, fallback: f64| {
            let value = index.get(key).unwrap_or(&NULL);
            if truthy(value) {
                to_number(value)
            } else {
                fallback
            }
        };
        let max_cells = crate::geo::js_max(1.0, number("max_cells_per_query", 48.0));
        let group_size = crate::geo::js_max(1.0, number("code_group_size", 16.0));
        let block_zoom = to_number(index.get("block_zoom").unwrap_or(&NULL));
        let index_facet = crate::util::json::string_or_empty(index.get("facet").unwrap_or(&NULL));
        let mut selected_groups: Vec<i64> = Vec::new();
        for code in &selected {
            let group = (*code as f64 / group_size).floor() as i64;
            if !selected_groups.contains(&group) {
                selected_groups.push(group);
            }
        }
        let mut levels: Vec<f64> = index.get("levels").and_then(Value::as_array).map(|items| items.iter().map(to_number).collect()).unwrap_or_default();
        levels.sort_by(|a, b| b.partial_cmp(a).unwrap_or(Ordering::Equal));
        let mut chosen: Option<(Vec<GeoCell>, u32, Vec<(String, GeoCell, i64)>)> = None;
        for candidate in levels {
            let zoom = candidate as u32;
            let next = match &geo.route {
                Some(route) => geo_cells_for_route(route, zoom, max_cells),
                None => geo_cells_for_boxes(&geo.boxes, zoom, max_cells),
            };
            let Some(next) = next else { continue };
            let mut requests: Vec<(String, GeoCell, i64)> = Vec::new();
            let mut seen: HashSet<String> = HashSet::new();
            for cell in &next {
                let block = geo_cell_block(cell, block_zoom);
                for group in &selected_groups {
                    let key = geo_cell_block_key(&geo.field, &index_facet, *group, &block);
                    if seen.insert(key.clone()) {
                        requests.push((key, block, *group));
                    }
                }
            }
            if requests.len() as f64 <= max_cells {
                chosen = Some((next, zoom, requests));
                break;
            }
        }
        let Some((cells, level, requests)) = chosen else { return Ok(None) };

        let keys: Vec<String> = requests.iter().map(|(key, _, _)| key.clone()).collect();
        let available = self.geo_cell_directory_entries(&index, &keys).await?;
        let mut block_stats = BatchStats { wanted: requests.len(), fetched: 0, groups: 0 };
        let decoded = self.load_geo_cell_blocks(&index, available, &mut block_stats).await?;
        let str_to_packed: HashMap<&str, GeoCellBlockKey> = requests
            .iter()
            .map(|(k, block, group)| {
                (
                    k.as_str(),
                    GeoCellBlockKey {
                        zoom: block.zoom as u8,
                        y: block.y,
                        x: block.x,
                        group: *group,
                    },
                )
            })
            .collect();
        let blocks_by_key: HashMap<GeoCellBlockKey, Rc<GeoCellBlock>> = decoded
            .into_iter()
            .filter_map(|(key, block)| str_to_packed.get(key.as_str()).map(|&packed| (packed, block)))
            .collect();
        let mut ordinals_by_leaf: HashMap<usize, Vec<usize>> = HashMap::new();
        for cell in &cells {
            let block = geo_cell_block(cell, block_zoom);
            for code in &selected {
                let group = (*code as f64 / group_size).floor() as i64;
                let bkey = GeoCellBlockKey {
                    zoom: block.zoom as u8,
                    y: block.y,
                    x: block.x,
                    group,
                };
                let Some(route) = blocks_by_key
                    .get(&bkey)
                    .and_then(|blk| blk.route_packed(level as u64, cell.x as u64, cell.y as u64, *code as u64))
                else {
                    continue;
                };
                for member in &route.members {
                    let accepted = ordinals_by_leaf.entry(member.leaf as usize).or_default();
                    for ordinal in &member.ordinals {
                        accepted.push(*ordinal as usize);
                    }
                }
            }
        }

        // A point can occur under multiple selected codes. Walk the union
        // in leaf order so ties and unsorted pages match a full point scan.
        for ordinals in ordinals_by_leaf.values_mut() {
            ordinals.sort_unstable();
            ordinals.dedup();
        }
        let mut wanted: Vec<usize> = ordinals_by_leaf.keys().copied().collect();
        wanted.sort_unstable();
        let Some(root) = self.load_geo_tree_root(&geo.field).await? else { return Ok(None) };
        let mut leaves: Vec<GeoLeafEntry> = Vec::new();
        if root.levels == 1 {
            let all = root.leaves.as_deref().unwrap_or(&[]);
            for index_value in &wanted {
                if let Some(leaf) = all.get(*index_value) {
                    leaves.push(leaf.clone());
                }
            }
        } else {
            let branches = root.branches.as_deref().unwrap_or(&[]);
            let mut branch_indexes: Vec<usize> = Vec::new();
            let mut position = 0usize;
            for index_value in &wanted {
                let value = *index_value as u64;
                while position + 1 < branches.len() && branches[position].first_leaf_index + branches[position].leaf_count <= value {
                    position += 1;
                }
                if let Some(branch) = branches.get(position) {
                    if value >= branch.first_leaf_index && value < branch.first_leaf_index + branch.leaf_count && !branch_indexes.contains(&branch.index) {
                        branch_indexes.push(branch.index);
                    }
                }
            }
            branch_indexes.sort_unstable();
            let selected_branches: Vec<&GeoBranchEntry> = branch_indexes.iter().filter_map(|i| branches.get(*i)).collect();
            let pages = self.load_geo_branch_pages(&geo.field, &root, &selected_branches, branch_stats).await?;
            let mut leaf_map: HashMap<usize, GeoLeafEntry> = HashMap::new();
            for page in &pages {
                for leaf in &page.leaves {
                    leaf_map.insert(leaf.index, leaf.clone());
                }
            }
            for index_value in &wanted {
                if let Some(leaf) = leaf_map.get(index_value) {
                    leaves.push(leaf.clone());
                }
            }
        }
        Ok(Some(CellRouting {
            leaves,
            ordinals_by_leaf,
            facet,
            level,
            cells: cells.len(),
            blocks_wanted: requests.len(),
            blocks_fetched: block_stats.fetched,
            block_fetch_groups: block_stats.groups,
        }))
    }

    /// `rowsToGeoCapsuleResults(rows, capsuleByDoc, context)`.
    async fn rows_to_geo_capsule_results(&self, rows: &[Row], capsules: &HashMap<i32, Map<String, Value>>) -> Result<(Vec<Value>, PayloadStats)> {
        let missing: Vec<Row> = rows.iter().filter(|(doc, _)| !capsules.contains_key(doc)).copied().collect();
        let hits = rows.len() - missing.len();
        if missing.is_empty() {
            let results = rows.iter().map(|(doc, score)| result_object(Value::Object(capsules[doc].clone()), *score, *doc)).collect();
            let stats = PayloadStats { lane: Some("geoCapsules".into()), pages: 0, overfetch_docs: 0, capsule_hits: Some(hits), capsule_misses: Some(0) };
            return Ok((results, stats));
        }
        let mut fallback = ResultContext::new(false, PreferDocPages::Unset);
        let hydrated = self.rows_to_results(&missing, &mut fallback).await?;
        let hydrated_by_doc: HashMap<i32, Value> = missing.iter().map(|(doc, _)| *doc).zip(hydrated).collect();
        let fallback_lane = if fallback.lane.is_empty() { None } else { Some(fallback.lane.clone()) };
        let lane = if hits > 0 { Some(format!("geoCapsules+{}", fallback_lane.clone().unwrap_or_else(|| "packedDocs".into()))) } else { fallback_lane };
        let stats = PayloadStats {
            lane,
            pages: fallback.pages,
            overfetch_docs: if fallback.overfetch_docs != 0 { fallback.overfetch_docs } else { missing.len() },
            capsule_hits: Some(hits),
            capsule_misses: Some(missing.len()),
        };
        let results = rows
            .iter()
            .map(|(doc, score)| match capsules.get(doc) {
                Some(capsule) => result_object(Value::Object(capsule.clone()), *score, *doc),
                None => hydrated_by_doc.get(doc).cloned().unwrap_or(Value::Null),
            })
            .collect();
        Ok((results, stats))
    }

    /// `runGeoBrowse` / `runGeoBrowseInner`.
    pub(crate) async fn run_geo_browse(
        &self,
        page: f64,
        size: usize,
        filters: &Filters,
        geo: &Rc<GeoPlan>,
        has_filters: bool,
        text_match_docs: Option<&[i32]>,
    ) -> Result<Option<Value>> {
        let offset = super::text::page_offset(page, size);
        let k = offset + size as f64;
        let doc_filter_plan = if has_filters { Some(self.make_doc_filter_plan(filters)?) } else { None };
        let near = geo.near;
        let radius = near.and_then(|n| n.radius_meters);
        let prominence_sorted = geo.prominence_sort;
        let distance_sorted = geo.sort || prominence_sorted;
        let route_sorted = geo.route_sort;
        let geo_ordered = distance_sorted || route_sorted;
        let mut tracking = Tracking::default();
        let geo_block_plan = if doc_filter_plan.as_ref().map(|p| p.active).unwrap_or(false) { Some(self.make_block_filter_plan(filters)?) } else { None };
        let geo_block_filter_ids = geo_block_plan.as_ref().map(|plan| GeoBlockFilterIds::build(&self.geo_block_filters(), plan));
        let mut cell_branch_stats = BatchStats::default();
        // Run sparse access masks and category-cell routing together so both
        // can intersect their leaf/ordinal sets instead of bypassing cell routing.
        let (root, (access, cell_routing)) = join2(
            self.load_geo_tree_root(&geo.field),
            join2(
                self.geo_access(geo, doc_filter_plan.as_ref()),
                self.geo_cell_routed_leaves(geo, doc_filter_plan.as_ref(), &mut cell_branch_stats),
            ),
        )
        .await;
        let (root, cell_routing) = (root?, cell_routing?);
        tracking.branch_fetch.add(cell_branch_stats);
        let Some(root) = root else { return Ok(None) };
        let selected = access.as_ref().and_then(|a| a.select(&root));
        // When both sparse access masks and cell routing are active, intersect
        // them so we only visit leaves and ordinals permitted by both.
        let cell_routing = match (cell_routing, selected.as_ref()) {
            (Some(mut routing), Some(access_map)) => {
                routing.ordinals_by_leaf.retain(|leaf_idx, ords| {
                    let Some(allowed) = access_map.get(leaf_idx) else {
                        return false;
                    };
                    ords.retain(|ord| allowed.binary_search(ord).is_ok());
                    !ords.is_empty()
                });
                routing.leaves.retain(|leaf| routing.ordinals_by_leaf.contains_key(&leaf.index));
                Some(routing)
            }
            (other, _) => other,
        };
        let effective_plan: Option<DocFilterPlan> = doc_filter_plan.map(|plan| {
            let mut plan = plan;
            if let Some(routing) = &cell_routing {
                plan.facets.retain(|(field, _)| Some(field) != routing.facet.as_ref());
            }
            if let Some(access) = access.as_ref().filter(|_| selected.is_some()) {
                plan.facets.retain(|(field, _)| !access.covers(field));
            }
            plan.active = !plan.facets.is_empty() || !plan.numbers.is_empty() || !plan.booleans.is_empty() || plan.geo.is_some();
            plan
        });
        let plan_active = effective_plan.as_ref().map(|p| p.active).unwrap_or(false);
        let bitmap_store = match &effective_plan {
            Some(plan) if plan.active => self.filter_bitmap_store_for_plan(plan).await?,
            _ => None,
        };
        let residual_fields = residual_filter_fields(effective_plan.as_ref(), bitmap_store.as_deref());
        let meta = if residual_fields.is_empty() { None } else { self.ensure_doc_values_manifest().await? };
        let chunk_size = meta.as_ref().map(|m| m.chunk_size_or(self.total()).max(1));
        // Compressed column size is a cheap hint for sparse facets. Only
        // change read order: exact membership and the full plan still decide.
        let first_facet = meta.as_ref().filter(|_| residual_fields.len() > 1 && cell_routing.is_some()).and_then(|meta| {
            effective_plan.as_ref()?.facets.iter()
                .filter(|(name, _)| residual_fields.contains(name))
                .filter_map(|(name, codes)| {
                    let field = meta.field(name)?;
                    let chunks = if field.lookup_chunks.is_empty() { &field.chunks } else { &field.lookup_chunks };
                    let bytes = chunks.iter().flatten().map(|c| c.pointer.length).fold(0u64, u64::saturating_add);
                    Some((bytes, name, codes))
                })
                .min_by_key(|(bytes, _, _)| *bytes)
        });
        let text_set: Option<HashSet<i32>> = text_match_docs.map(|docs| docs.iter().copied().collect());

        let k_cap = if prominence_sorted {
            let need = k.ceil().max(0.0) as usize;
            if need == 0 { 0 } else { (need.saturating_mul(2).saturating_add(4)).clamp(20, 32).max(need) }
        } else {
            k.ceil().max(0.0) as usize
        };
        let radius_a = radius.map(radius_to_haversine_a);
        let mut best_heap: BinaryHeap<BestItem> = BinaryHeap::with_capacity(k_cap.min(1024));
        let mut collected: Vec<(i32, f64, Option<(Rc<CachedLeaf>, usize)>)> = Vec::new();
        let mut distances: HashMap<i32, f64> = HashMap::new();
        let mut leaves_visited = 0usize;
        let mut points_scanned = 0usize;
        let mut points_accepted = 0usize;
        let mut definite_leaves = 0usize;
        let mut stopped_early = false;
        let mut kth_dist_meters = f64::INFINITY;
        let mut kth_a = f64::INFINITY;
        let reverse = geo.route_reverse;
        let route_order = |found: &RouteMatch| -> f64 {
            let total = geo.route.as_ref().map(|r| r.total_meters).unwrap_or(0.0);
            let directed_progress = if reverse { total - found.progress_meters } else { found.progress_meters };
            let directed_position = if reverse { total - geo.route_position_meters } else { geo.route_position_meters };
            let behind = crate::geo::js_max(0.0, directed_position - directed_progress);
            let ahead = crate::geo::js_max(0.0, directed_progress - directed_position);
            let viewport = match geo.viewport_anchor {
                Some((lat, lon)) => haversine_meters_e7(
                    lat_to_e7_f64(lat).unwrap_or(0) as f64,
                    lon_to_e7_f64(lon).unwrap_or(0) as f64,
                    lat_to_e7_f64(found.rejoin_point.lat).unwrap_or(0) as f64,
                    lon_to_e7_f64(found.rejoin_point.lon).unwrap_or(0) as f64,
                ),
                None => 0.0,
            };
            found.distance_meters + ahead * 0.002 + viewport * 0.025 + behind * 1.25
        };

        let first_batch_hint = if text_match_docs.is_some() { GEO_TEXT_LEAF_PAGE_FIRST_BATCH_SIZE } else { GEO_LEAF_PAGE_FIRST_BATCH_SIZE };
        let mut stream = match &cell_routing {
            Some(routing) => {
                LeafStream::routed(self, geo, root.clone(), &routing.leaves, distance_sorted, tracking, geo_block_plan.as_ref(), geo_block_filter_ids.as_ref(), first_batch_hint)
            }
            None => LeafStream::tree(self, geo, root.clone(), distance_sorted, tracking, geo_block_plan.as_ref(), geo_block_filter_ids.as_ref(), first_batch_hint, selected.as_ref()),
        };
        if !residual_fields.is_empty() && first_facet.is_none() && distance_sorted {
            stream.max_batch = stream.max_batch.min(16);
        }
        let capsules_enabled = self.options.get("geoCapsules") != &Value::Bool(false);
        let ordinals = |index: usize, count: usize| {
            let all = if cell_routing.is_none() && selected.is_none() { count } else { 0 };
            let routed = cell_routing.as_ref().and_then(|r| r.ordinals_by_leaf.get(&index))
                .or_else(|| selected.as_ref().and_then(|a| a.get(&index)));
            (0..all).chain(routed.into_iter().flatten().copied().take_while(move |i| *i < count))
        };
        // Evaluate geometry ONCE per ordinal and reuse the result across
        // doc-value prefetch gating and final ranking/collection.
        let eval_point = |definite: bool, lat_e7: i64, lon_e7: i64| -> Option<(f64, Option<RouteMatch>)> {
            if let Some(route) = &geo.route {
                if !definite && !geo.boxes.is_empty() && !geo.boxes.iter().any(|b| crate::geo::box_contains_point_e7(b, lat_e7, lon_e7)) {
                    return None;
                }
                let found = match_point_to_route(route, lat_e7 as f64 / 1e7, lon_e7 as f64 / 1e7).ok().flatten()?;
                if found.distance_meters > route.corridor_meters {
                    return None;
                }
                let dist_key = if let Some(near) = near {
                    let a = haversine_a_e7(near.lat_e7 as f64, near.lon_e7 as f64, lat_e7 as f64, lon_e7 as f64);
                    if radius_a.is_some_and(|ra| a > ra) {
                        return None;
                    }
                    a
                } else {
                    0.0
                };
                return Some((dist_key, Some(found)));
            }
            if let Some(near) = near {
                if !definite && radius_a.is_none() && !geo.boxes.is_empty() && !geo.boxes.iter().any(|b| crate::geo::box_contains_point_e7(b, lat_e7, lon_e7)) {
                    return None;
                }
                let a = haversine_a_e7(near.lat_e7 as f64, near.lon_e7 as f64, lat_e7 as f64, lon_e7 as f64);
                if radius_a.is_some_and(|ra| a > ra) {
                    return None;
                }
                return Some((a, None));
            }
            if !definite && !geo.boxes.is_empty() && !geo.boxes.iter().any(|b| crate::geo::box_contains_point_e7(b, lat_e7, lon_e7)) {
                return None;
            }
            Some((0.0, None))
        };
        let mut prefetched = 0;
        loop {
            let cutoff = if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap { kth_dist_meters } else { f64::INFINITY };
            let Some((candidate, leaf_page)) = stream.next(cutoff).await? else { break };
            if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap && candidate.min_dist > kth_dist_meters {
                stopped_early = true;
                break;
            }
            leaves_visited += 1;
            if candidate.geo_definite {
                definite_leaves += 1;
            }
            points_scanned += leaf_page.count;
            let mut code_data: Option<ValueStore> = bitmap_store.clone().map(|bitmaps| ValueStore { bitmaps: Some(bitmaps), ..Default::default() });
            // Evaluated candidates for this leaf: (ordinal, doc, dist_key, route_match).
            let mut leaf_candidates: Vec<(usize, i32, f64, Option<RouteMatch>)> = Vec::new();
            if !residual_fields.is_empty() {
                if let Some((_, name, _)) = first_facet {
                    if prefetched == 0 {
                        let mut ids = Vec::new();
                        for (c, leaf) in std::iter::once((&candidate, &leaf_page)).chain(stream.ready.iter().map(|(c, leaf)| (c, leaf))) {
                            for i in ordinals(c.item.index, leaf.count) {
                                let doc = leaf.docs[i] as i32;
                                if text_set.as_ref().is_some_and(|set| !set.contains(&doc))
                                    || bitmap_store.as_ref().is_some_and(|store| !store.matches_doc(doc))
                                    || chunk_size.is_some_and(|sz| !self.chunk_may_pass(doc as usize / sz, effective_plan.as_ref()))
                                {
                                    continue;
                                }
                                let Some((dist_key, _)) = eval_point(c.geo_definite, leaf.lats_e7[i] as i64, leaf.lons_e7[i] as i64) else {
                                    continue;
                                };
                                if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap && dist_key > kth_a {
                                    continue;
                                }
                                ids.push(doc);
                            }
                        }
                        self.ensure_doc_values_for_docs(std::slice::from_ref(name), &ids).await?;
                        prefetched = stream.ready.len();
                    } else {
                        prefetched -= 1;
                    }
                } else if prefetched == 0 && !stream.ready.is_empty() {
                    let mut ids = Vec::new();
                    for (c, leaf) in std::iter::once((&candidate, &leaf_page)).chain(stream.ready.iter().map(|(c, leaf)| (c, leaf))) {
                        if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap && c.min_dist > kth_dist_meters {
                            continue;
                        }
                        for i in ordinals(c.item.index, leaf.count) {
                            let doc = leaf.docs[i] as i32;
                            if text_set.as_ref().is_some_and(|set| !set.contains(&doc))
                                || bitmap_store.as_ref().is_some_and(|store| !store.matches_doc(doc))
                                || chunk_size.is_some_and(|sz| !self.chunk_may_pass(doc as usize / sz, effective_plan.as_ref()))
                            {
                                continue;
                            }
                            let Some((dist_key, _)) = eval_point(c.geo_definite, leaf.lats_e7[i] as i64, leaf.lons_e7[i] as i64) else {
                                continue;
                            };
                            if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap && dist_key > kth_a {
                                continue;
                            }
                            ids.push(doc);
                        }
                    }
                    if !ids.is_empty() {
                        self.ensure_doc_values_for_docs(&residual_fields, &ids).await?;
                    }
                    prefetched = stream.ready.len();
                } else if prefetched > 0 {
                    prefetched -= 1;
                }
                let mut docs = Vec::new();
                for i in ordinals(candidate.item.index, leaf_page.count) {
                    let doc = leaf_page.docs[i] as i32;
                    if text_set.as_ref().is_some_and(|set| !set.contains(&doc))
                        || bitmap_store.as_ref().is_some_and(|store| !store.matches_doc(doc))
                        || chunk_size.is_some_and(|sz| !self.chunk_may_pass(doc as usize / sz, effective_plan.as_ref()))
                        || first_facet.is_some_and(|(_, name, codes)| !self.doc_value(name, doc).facet_matches(codes))
                    {
                        continue;
                    }
                    let Some((dist_key, route_match)) = eval_point(candidate.geo_definite, leaf_page.lats_e7[i] as i64, leaf_page.lons_e7[i] as i64) else {
                        continue;
                    };
                    if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap && dist_key > kth_a {
                        continue;
                    }
                    leaf_candidates.push((i, doc, dist_key, route_match));
                    docs.push(doc);
                }
                if docs.is_empty() {
                    continue;
                }
                code_data = merge_value_stores(self.value_store_for_docs(&residual_fields, &docs).await?, bitmap_store.clone());
            } else {
                for i in ordinals(candidate.item.index, leaf_page.count) {
                    let doc = leaf_page.docs[i] as i32;
                    if text_set.as_ref().is_some_and(|set| !set.contains(&doc)) {
                        continue;
                    }
                    let Some((dist_key, route_match)) = eval_point(candidate.geo_definite, leaf_page.lats_e7[i] as i64, leaf_page.lons_e7[i] as i64) else {
                        continue;
                    };
                    if distance_sorted && k_cap > 0 && best_heap.len() >= k_cap && dist_key > kth_a {
                        continue;
                    }
                    leaf_candidates.push((i, doc, dist_key, route_match));
                }
            }
            for (i, doc, dist_key, route_match) in leaf_candidates {
                if plan_active {
                    if let Some(plan) = &effective_plan {
                        if !self.passes_filter_plan(doc, code_data.as_ref(), plan, None) {
                            continue;
                        }
                    }
                }
                points_accepted += 1;
                let capsule = (capsules_enabled && leaf_page.columns.is_some()).then(|| (leaf_page.clone(), i));
                if geo_ordered {
                    if k_cap == 0 {
                        continue;
                    }
                    let order = if route_sorted { route_match.as_ref().map(route_order).unwrap_or(f64::NAN) } else { dist_key };
                    if best_heap.len() < k_cap {
                        best_heap.push(BestItem { doc, dist: order, route_match, capsule });
                        if distance_sorted && best_heap.len() == k_cap {
                            kth_a = best_heap.peek().unwrap().dist;
                            kth_dist_meters = haversine_a_to_meters(kth_a);
                        }
                    } else if let Some(worst) = best_heap.peek() {
                        if order < worst.dist || (order == worst.dist && doc < worst.doc) {
                            best_heap.pop(); // Drops evicted capsule Rc immediately!
                            best_heap.push(BestItem { doc, dist: order, route_match, capsule });
                            if distance_sorted {
                                kth_a = best_heap.peek().unwrap().dist;
                                kth_dist_meters = haversine_a_to_meters(kth_a);
                            }
                        }
                    }
                } else {
                    if near.is_some() {
                        distances.insert(doc, haversine_a_to_meters(dist_key));
                    }
                    collected.push((doc, 0.0, capsule));
                    if collected.len() as f64 >= k {
                        stopped_early = true;
                        break;
                    }
                }
            }
            if stopped_early {
                break;
            }
        }
        let tracking = stream.tracking;
        drop(stream);

        let mut best: Vec<BestItem> = if geo_ordered {
            let mut v = best_heap.into_vec();
            v.sort();
            v
        } else {
            Vec::new()
        };
        let mut prom_scores: HashMap<i32, f64> = HashMap::new();
        let prominence_pool = best.len();
        if prominence_sorted && !best.is_empty() {
            let prior_field = self
                .active_rank_prior()
                .and_then(|(cfg, _)| cfg.get("field").and_then(Value::as_str).map(str::to_string))
                .filter(|f| !f.is_empty());
            if let Some(field) = &prior_field {
                let pool_docs: Vec<i32> = best.iter().map(|item| item.doc).collect();
                self.ensure_doc_values_for_docs(std::slice::from_ref(field), &pool_docs).await?;
            }
            let scale_meters = radius.map(|r| (r * 0.25).clamp(2500.0, 7500.0)).unwrap_or(5000.0);
            let mut scored: Vec<(BestItem, f64, f64)> = best
                .into_iter()
                .map(|item| {
                    let dist_m = haversine_a_to_meters(item.dist);
                    let prom = prior_field
                        .as_deref()
                        .and_then(|field| self.doc_value(field, item.doc).as_number())
                        .filter(|v| v.is_finite() && *v > 0.0)
                        .unwrap_or(0.0);
                    let score = prominence_score(prom, dist_m, scale_meters);
                    (item, score, dist_m)
                })
                .collect();
            scored.sort_by(|a, b| {
                b.1.total_cmp(&a.1)
                    .then_with(|| a.2.total_cmp(&b.2))
                    .then_with(|| a.0.doc.cmp(&b.0.doc))
            });
            best = scored
                .into_iter()
                .map(|(item, score, _)| {
                    prom_scores.insert(item.doc, (score * 1e6).round() / 1e6);
                    item
                })
                .collect();
        }
        let mut capsule_by_doc: HashMap<i32, Map<String, Value>> = HashMap::new();
        let rows: Vec<Row> = if geo_ordered {
            let (from, to) = super::federation::slice_bounds(best.len(), offset, offset + size as f64);
            let mut slice_rows = Vec::with_capacity(to.saturating_sub(from));
            for item in &mut best[from..to] {
                if let Some((leaf, ordinal)) = item.capsule.take() {
                    capsule_by_doc.insert(item.doc, leaf.row(ordinal)?);
                }
                if distance_sorted {
                    distances.insert(item.doc, haversine_a_to_meters(item.dist));
                }
                let score = if prominence_sorted { prom_scores.get(&item.doc).copied().unwrap_or(0.0) } else { 0.0 };
                slice_rows.push((item.doc, score));
            }
            slice_rows
        } else {
            let (from, to) = super::federation::slice_bounds(collected.len(), offset, offset + size as f64);
            let mut slice_rows = Vec::with_capacity(to.saturating_sub(from));
            for (doc, score, capsule) in &mut collected[from..to] {
                if let Some((leaf, ordinal)) = capsule.take() {
                    capsule_by_doc.insert(*doc, leaf.row(ordinal)?);
                }
                slice_rows.push((*doc, *score));
            }
            slice_rows
        };
        let mut route_matches: HashMap<i32, (Option<RouteMatch>, f64)> = HashMap::new();
        if route_sorted {
            for item in &best {
                route_matches.insert(item.doc, (item.route_match.clone(), item.dist));
            }
        }
        let (mut results, payload) = if !capsule_by_doc.is_empty() {
            self.rows_to_geo_capsule_results(&rows, &capsule_by_doc).await?
        } else {
            let mut context = ResultContext::new(false, PreferDocPages::Yes);
            let results = self.rows_to_results(&rows, &mut context).await?;
            (results, PayloadStats::from_context(&context))
        };
        if near.is_some() {
            for result in results.iter_mut() {
                let Some(object) = result.as_object_mut() else { continue };
                let index = object.get("index").and_then(Value::as_i64).map(|i| i as i32);
                if let Some(dist) = index.and_then(|i| distances.get(&i)) {
                    object.insert("distanceMeters".into(), rounded_distance_meters(*dist));
                }
            }
        }
        if let Some(route) = &geo.route {
            for result in results.iter_mut() {
                let Some(object) = result.as_object_mut() else { continue };
                let index = object.get("index").and_then(Value::as_i64).map(|i| i as i32);
                let routed = index.and_then(|i| route_matches.get(&i));
                let mut found = routed.and_then(|(found, _)| found.clone());
                if found.is_none() {
                    let lat = number_of_property(object, "lat");
                    let lon = number_of_property(object, "lon");
                    if lat.is_finite() && lon.is_finite() {
                        found = match_point_to_route(route, lat, lon).ok().flatten();
                    }
                }
                let Some(found) = found else { continue };
                let Some(public) = route_match_json(&found) else { continue };
                attach_route_fields(object, public, routed.map(|(_, rank)| *rank));
            }
        }
        let matched = if route_sorted {
            points_accepted
        } else if distance_sorted {
            best.len()
        } else {
            collected.len()
        };
        // Sparse routing may exhaust the last eligible leaf before the usual
        // distance cutoff. Keep the capped nearest-page total, but never call
        // it exact when more matching points were seen than fit in the page.
        let truncated = selected.is_some() && distance_sorted && points_accepted > matched;
        let exact_total = !stopped_early && !truncated;
        let mut lane = String::from(if prominence_sorted {
            "prominence"
        } else if distance_sorted {
            "nearest"
        } else if route_sorted {
            "route"
        } else {
            "browse"
        });
        if text_match_docs.is_some() {
            lane.push_str("Text");
        }
        if cell_routing.is_some() {
            lane.push_str("CategoryCells");
        }
        let mut stats = Map::new();
        stats.insert("exact".into(), json!(exact_total));
        stats.insert("topKProven".into(), json!(geo_ordered || exact_total));
        stats.insert("geoLane".into(), json!(lane));
        stats.insert("geoField".into(), json!(geo.field));
        stats.insert("geoDistanceSorted".into(), json!(distance_sorted));
        if prominence_sorted {
            stats.insert("geoProminenceSorted".into(), json!(true));
            stats.insert("geoProminencePool".into(), json!(prominence_pool));
        }
        stats.insert("geoRouteSorted".into(), json!(route_sorted));
        if let Some(route) = &geo.route {
            stats.insert("geoRouteMeters".into(), num(js_round(route.total_meters)));
            stats.insert("geoRouteSegments".into(), json!(route.segments.len()));
            stats.insert("geoRouteCorridorMeters".into(), num(route.corridor_meters));
            stats.insert("geoRouteDirection".into(), json!(if geo.route_reverse { "reverse" } else { "forward" }));
        }
        stats.insert("geoTreeLevels".into(), json!(root.levels));
        stats.insert("geoDirectoryLeaves".into(), json!(root.leaf_count));
        stats.insert("geoCandidateBranches".into(), json!(tracking.candidate_branches));
        stats.insert("geoBranchPagesFetched".into(), json!(tracking.branch_fetch.fetched));
        stats.insert("geoCandidateLeaves".into(), json!(tracking.candidate_leaves));
        if selected.is_some() {
            stats.insert("geoAccessIndex".into(), json!(true));
        }
        stats.insert("geoCategoryCellLevel".into(), cell_routing.as_ref().map(|r| json!(r.level)).unwrap_or(Value::Null));
        stats.insert("geoCategoryCells".into(), json!(cell_routing.as_ref().map(|r| r.cells).unwrap_or(0)));
        stats.insert("geoCategoryCellBlocksWanted".into(), json!(cell_routing.as_ref().map(|r| r.blocks_wanted).unwrap_or(0)));
        stats.insert("geoCategoryCellBlocksFetched".into(), json!(cell_routing.as_ref().map(|r| r.blocks_fetched).unwrap_or(0)));
        stats.insert("geoCategoryCellBlockFetchGroups".into(), json!(cell_routing.as_ref().map(|r| r.block_fetch_groups).unwrap_or(0)));
        stats.insert("geoCategoryCellLeaves".into(), json!(cell_routing.as_ref().map(|r| r.leaves.len()).unwrap_or(0)));
        stats.insert("geoLeavesVisited".into(), json!(leaves_visited));
        stats.insert("geoDefiniteLeaves".into(), json!(definite_leaves));
        stats.insert("geoLeafPagesPrefetched".into(), json!(tracking.leaf_fetch.wanted));
        stats.insert("geoLeafPagesFetched".into(), json!(tracking.leaf_fetch.fetched));
        stats.insert("geoLeafPageFetchGroups".into(), json!(tracking.leaf_fetch.groups));
        stats.insert("geoPointsScanned".into(), json!(points_scanned));
        stats.insert("geoPointsAccepted".into(), json!(points_accepted));
        stats.insert("geoCapsuleHits".into(), json!(payload.capsule_hits.unwrap_or(0)));
        stats.insert("geoCapsuleMisses".into(), json!(payload.capsule_misses.unwrap_or(rows.len())));
        payload.write(&mut stats);
        Ok(Some(json!({
            "total": if exact_total { json!(matched) } else { num(super::text::js_max(matched as f64, k)) },
            "results": results,
            "page": num(page),
            "size": size,
            "approximate": !exact_total,
            "stats": Value::Object(stats)
        })))
    }

    /// `estimateGeoFilterDocValueBytes(geoPlan, verifiedDocs)`.
    async fn estimate_geo_filter_doc_value_bytes(&self, geo: &GeoPlan, verified_docs: usize) -> Result<Option<f64>> {
        self.ensure_doc_values_manifest().await?;
        let Some(meta) = self.doc_values_meta() else { return Ok(None) };
        let mut bytes = 0.0f64;
        for field in [&geo.lat_field, &geo.lon_field] {
            let Some(field_meta) = meta.field(field) else { continue };
            let mut chunk_count = 0usize;
            let mut chunk_bytes = 0.0f64;
            for chunk in field_meta.chunks.iter().flatten() {
                chunk_count += 1;
                chunk_bytes += chunk.pointer.length as f64;
            }
            if chunk_count == 0 {
                continue;
            }
            bytes += (verified_docs.min(chunk_count) as f64) * (chunk_bytes / chunk_count as f64);
        }
        Ok(if bytes != 0.0 && !bytes.is_nan() { Some(bytes) } else { None })
    }

    /// `buildGeoDocSetIfCheap(geoPlan, textPostingsEstimate, filters)`.
    pub(crate) async fn build_geo_doc_set_if_cheap(&self, geo: &Rc<GeoPlan>, estimate: Option<usize>, filters: &Filters) -> Result<()> {
        if !geo.filtered {
            return Ok(());
        }
        let Some(root) = self.load_geo_tree_root(&geo.field).await? else { return Ok(()) };
        self.ensure_facet_dictionaries(&filters.facet_fields()).await?;
        let block_plan = self.make_block_filter_plan(filters)?;
        let block_filter_ids = GeoBlockFilterIds::build(&self.geo_block_filters(), &block_plan);
        let mut tracking = Tracking::default();
        let mut candidate_points: u64 = 0;
        let mut candidate_leaf_bytes: u64 = 0;
        if root.levels == 1 {
            for leaf in root.leaves.as_deref().unwrap_or(&[]) {
                if geo_candidate(geo, &leaf.bbox, leaf.filters.as_ref(), Some(&block_plan), Some(&block_filter_ids)).is_some() {
                    candidate_points += leaf.count;
                    candidate_leaf_bytes += leaf.pointer.length;
                }
            }
        } else {
            let candidates: Vec<&GeoBranchEntry> = root
                .branches
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter(|branch| geo_candidate(geo, &branch.bbox, branch.filters.as_ref(), Some(&block_plan), Some(&block_filter_ids)).is_some())
                .collect();
            if candidates.len() > 32 {
                return Ok(());
            }
            let pages = self.load_geo_branch_pages(&geo.field, &root, &candidates, &mut tracking.branch_fetch).await?;
            for page in &pages {
                for leaf in &page.leaves {
                    if geo_candidate(geo, &leaf.bbox, leaf.filters.as_ref(), Some(&block_plan), Some(&block_filter_ids)).is_some() {
                        candidate_points += leaf.count;
                        candidate_leaf_bytes += leaf.pointer.length;
                    }
                }
            }
        }
        if candidate_points > self.options.geo_text_max_candidate_points as u64 {
            let Some(estimate) = estimate.filter(|e| *e > 0) else { return Ok(()) };
            if candidate_points > GEO_TEXT_DOC_SET_HARD_CAP {
                return Ok(());
            }
            let doc_value_bytes = self.estimate_geo_filter_doc_value_bytes(geo, estimate).await?;
            match doc_value_bytes {
                Some(bytes) if (candidate_leaf_bytes as f64) < bytes => {}
                _ => return Ok(()),
            }
        }
        let mut doc_set: HashSet<i32> = HashSet::new();
        let mut stream = LeafStream::tree(self, geo, root.clone(), false, tracking, Some(&block_plan), Some(&block_filter_ids), GEO_LEAF_PAGE_FIRST_BATCH_SIZE, None);
        while let Some((candidate, leaf_page)) = stream.next(f64::INFINITY).await? {
            for i in 0..leaf_page.count {
                if candidate.geo_definite || geo.point_matches_e7(leaf_page.lats_e7[i] as i64, leaf_page.lons_e7[i] as i64) {
                    doc_set.insert(leaf_page.docs[i] as i32);
                }
            }
        }
        let tracking = stream.tracking;
        drop(stream);
        let matched = doc_set.len();
        *geo.doc_set.borrow_mut() = Some(doc_set);
        // Stored in the response shape `executeSearch` merges into stats
        // (`geoCandidateLeaves`, `geoPointsScanned`, ...).
        let mut stats = Map::new();
        stats.insert("geoCandidateLeaves".into(), json!(tracking.candidate_leaves));
        stats.insert("geoPointsScanned".into(), json!(candidate_points));
        stats.insert("geoPointsAccepted".into(), json!(matched));
        stats.insert("geoLeafPagesFetched".into(), json!(tracking.leaf_fetch.fetched));
        stats.insert("geoLeafPageFetchGroups".into(), json!(tracking.leaf_fetch.groups));
        *geo.doc_set_stats.borrow_mut() = Some(stats);
        Ok(())
    }

    /// `runGeoTextNearestByDocValues`.
    async fn run_geo_text_nearest_by_doc_values(
        &self,
        page: f64,
        size: usize,
        filters: &Filters,
        geo: &GeoPlan,
        has_filters: bool,
        match_docs: &[i32],
    ) -> Result<Option<Value>> {
        let option = self.options.get("geoTextNearestDocValues");
        if option == &Value::Bool(false) {
            return Ok(None);
        }
        let forced = option == &Value::Bool(true);
        let Some(root) = self.load_geo_tree_root(&geo.field).await? else { return Ok(None) };
        if root.total == 0 {
            return Ok(None);
        }
        let offset = super::text::page_offset(page, size);
        let k = offset + size as f64;
        let expected_traversal_bytes = k * (root.total as f64 / match_docs.len() as f64) * GEO_TEXT_NEAREST_POINT_BYTES_ESTIMATE;
        let mut doc_value_bytes = None;
        if !forced {
            if expected_traversal_bytes < GEO_TEXT_NEAREST_MIN_TRAVERSAL_BYTES {
                return Ok(None);
            }
            doc_value_bytes = self.estimate_geo_filter_doc_value_bytes(geo, match_docs.len()).await?;
            match doc_value_bytes {
                Some(bytes) if bytes < expected_traversal_bytes => {}
                _ => return Ok(None),
            }
        }
        let doc_filter_plan = if has_filters { Some(self.make_doc_filter_plan(filters)?) } else { None };
        let plan_active = doc_filter_plan.as_ref().map(|p| p.active).unwrap_or(false);
        let bitmap_store = match &doc_filter_plan {
            Some(plan) if plan.active => self.filter_bitmap_store_for_plan(plan).await?,
            _ => None,
        };
        let residual = residual_filter_fields(doc_filter_plan.as_ref(), bitmap_store.as_deref());
        let mut fields = vec![geo.lat_field.clone(), geo.lon_field.clone()];
        fields.extend(residual);
        let store = self.value_store_for_docs(&fields, match_docs).await?;
        let code_data = merge_value_stores(store.clone(), bitmap_store);
        let mut matched: Vec<(i32, f64)> = Vec::new();
        for &doc in match_docs {
            let lat = self.value_for_doc(store.as_ref(), &geo.lat_field, doc).as_number().and_then(lat_to_e7_f64);
            let lon = self.value_for_doc(store.as_ref(), &geo.lon_field, doc).as_number().and_then(lon_to_e7_f64);
            let (Some(lat_e7), Some(lon_e7)) = (lat, lon) else { continue };
            if !geo.point_matches_e7(lat_e7, lon_e7) {
                continue;
            }
            if plan_active {
                if let Some(plan) = &doc_filter_plan {
                    if !self.passes_filter_plan(doc, code_data.as_ref(), plan, None) {
                        continue;
                    }
                }
            }
            let dist_a = match geo.near {
                Some(near) => haversine_a_e7(near.lat_e7 as f64, near.lon_e7 as f64, lat_e7 as f64, lon_e7 as f64),
                None => 0.0,
            };
            matched.push((doc, dist_a));
        }
        let total_matched = matched.len();
        let k_select = (k.ceil().max(0.0) as usize).min(total_matched);
        let cmp = |a: &(i32, f64), b: &(i32, f64)| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0));
        if k_select > 0 && k_select < total_matched {
            matched.select_nth_unstable_by(k_select, cmp);
            matched[..k_select].sort_by(cmp);
        } else {
            matched.sort_by(cmp);
        }
        let (from, to) = super::federation::slice_bounds(total_matched, offset, offset + size as f64);
        let slice = &matched[from..to];
        let rows: Vec<Row> = slice.iter().map(|(doc, _)| (*doc, 0.0)).collect();
        let mut context = ResultContext::new(false, PreferDocPages::Yes);
        let mut results = self.rows_to_results(&rows, &mut context).await?;
        if geo.near.is_some() {
            let by_doc: HashMap<i32, f64> = slice.iter().map(|&(doc, a)| (doc, haversine_a_to_meters(a))).collect();
            for result in results.iter_mut() {
                let Some(object) = result.as_object_mut() else { continue };
                let index = object.get("index").and_then(Value::as_i64).map(|i| i as i32);
                if let Some(dist) = index.and_then(|i| by_doc.get(&i)) {
                    object.insert("distanceMeters".into(), rounded_distance_meters(*dist));
                }
            }
        }
        let mut stats = Map::new();
        stats.insert("exact".into(), json!(true));
        stats.insert("geoLane".into(), json!("nearestTextDocValues"));
        stats.insert("geoField".into(), json!(geo.field));
        stats.insert("geoDistanceSorted".into(), json!(true));
        stats.insert("geoRouteSorted".into(), json!(false));
        if let Some(bytes) = doc_value_bytes {
            stats.insert("geoDocValueBytesEstimated".into(), num(js_round(bytes)));
        }
        stats.insert("geoTraversalBytesEstimated".into(), num(js_round(expected_traversal_bytes)));
        PayloadStats::from_context(&context).write(&mut stats);
        Ok(Some(json!({
            "total": total_matched,
            "results": results,
            "page": num(page),
            "size": size,
            "approximate": false,
            "stats": Value::Object(stats)
        })))
    }

    /// The text + `geo.sort` branch of `executeSearch`: resolve the exact
    /// text match set, then order it by distance or route position.
    pub(crate) async fn run_geo_text_sorted(&self, page: f64, size: usize, filters: &Filters, geo: &Rc<GeoPlan>, base_terms: &[String]) -> Result<Value> {
        // The tree root fetch overlaps the posting reads; its failure is
        // ignored here (the ordering lanes retry it).
        let (_, matched) = join2(self.load_geo_tree_root(&geo.field), self.collect_text_match_docs(base_terms)).await;
        let Some((docs, match_stats)) = matched? else {
            return Err(Error::with_code(GEO_TEXT_SORT_BUDGET_MESSAGE, "RANGEFIND_GEO_TEXT_SORT_BUDGET"));
        };
        let has_filters = filters.has_filters();
        self.ensure_facet_dictionaries(&filters.facet_fields()).await?;
        let mut response = if docs.is_empty() {
            Some(json!({
                "total": 0,
                "results": [],
                "page": num(page),
                "size": size,
                "approximate": false,
                "stats": {
                    "exact": true,
                    "geoLane": if geo.route_sort { "routeTextEmpty" } else { "nearestTextEmpty" },
                    "geoField": geo.field,
                    "geoDistanceSorted": geo.sort,
                    "geoRouteSorted": geo.route_sort
                }
            }))
        } else if !geo.route_sort {
            self.run_geo_text_nearest_by_doc_values(page, size, filters, geo, has_filters, &docs).await?
        } else {
            None
        };
        if response.is_none() {
            response = self.run_geo_browse(page, size, filters, geo, has_filters, Some(&docs)).await?;
        }
        let Some(mut response) = response else {
            return Err(Error::new("Rangefind: geo tree is unavailable for geographic sorting."));
        };
        let stat = |key: &str| match_stats.get(key).cloned().unwrap_or(Value::Null);
        if !response.get("stats").map(Value::is_object).unwrap_or(false) {
            response["stats"] = json!({});
        }
        if let Some(stats) = response["stats"].as_object_mut() {
            stats.insert("textMatchDocs".into(), json!(docs.len()));
            stats.insert("textMatchTerms".into(), stat("terms"));
            stats.insert("textMatchMinShouldMatch".into(), stat("minShouldMatch"));
            stats.insert("textMatchBlocksDecoded".into(), stat("blocksDecoded"));
            stats.insert("textMatchPostingsDecoded".into(), stat("postingsDecoded"));
        }
        Ok(response)
    }

    /// `attachGeoDistances(response, geoPlan)`.
    pub(crate) async fn attach_geo_distances(&self, mut response: Value, geo: Option<&Rc<GeoPlan>>) -> Result<Value> {
        let Some(geo) = geo else { return Ok(response) };
        if geo.near.is_none() && geo.route.is_none() {
            return Ok(response);
        }
        let indexes: Vec<i32> = match response.get("results").and_then(Value::as_array) {
            Some(results) if !results.is_empty() => results.iter().filter_map(|r| integer_index(r.get("index"))).collect(),
            _ => return Ok(response),
        };
        if indexes.is_empty() {
            return Ok(response);
        }
        let fields = vec![geo.lat_field.clone(), geo.lon_field.clone()];
        let store = self.value_store_for_docs(&fields, &indexes).await?;
        if let Some(results) = response.get_mut("results").and_then(Value::as_array_mut) {
            for result in results.iter_mut() {
                let Some(doc) = integer_index(result.get("index")) else { continue };
                let lat = self.value_for_doc(store.as_ref(), &geo.lat_field, doc).as_number().and_then(lat_to_e7_f64);
                let lon = self.value_for_doc(store.as_ref(), &geo.lon_field, doc).as_number().and_then(lon_to_e7_f64);
                let (Some(lat_e7), Some(lon_e7)) = (lat, lon) else { continue };
                let Some(object) = result.as_object_mut() else { continue };
                if let Some(near) = geo.near {
                    let dist = haversine_meters_e7(near.lat_e7 as f64, near.lon_e7 as f64, lat_e7 as f64, lon_e7 as f64);
                    object.insert("distanceMeters".into(), rounded_distance_meters(dist));
                }
                if let Some(route) = &geo.route {
                    let found = match_point_to_route(route, lat_e7 as f64 / 1e7, lon_e7 as f64 / 1e7)?;
                    if let Some(public) = found.as_ref().and_then(route_match_json) {
                        attach_route_fields(object, public, None);
                    }
                }
            }
        }
        if let Some(boost) = geo.boost {
            let mut window = 0usize;
            if let Some(results) = response.get_mut("results").and_then(Value::as_array_mut) {
                for result in results.iter_mut() {
                    let Some(object) = result.as_object_mut() else { continue };
                    let Some(distance) = object.get("distanceMeters").filter(|v| !v.is_null()).map(to_number) else { continue };
                    let score = object.get("score").map(to_number).unwrap_or(f64::NAN);
                    object.insert("score".into(), num(score + boost.weight * boost.pivot_meters / (boost.pivot_meters + distance)));
                }
                results.sort_by(|a, b| {
                    let score = |v: &Value| v.get("score").map(to_number).unwrap_or(f64::NAN);
                    let index = |v: &Value| v.get("index").map(to_number).unwrap_or(f64::NAN);
                    let diff = score(b) - score(a);
                    let diff = if diff == 0.0 || diff.is_nan() { index(a) - index(b) } else { diff };
                    if diff < 0.0 {
                        Ordering::Less
                    } else if diff > 0.0 {
                        Ordering::Greater
                    } else {
                        Ordering::Equal
                    }
                });
                window = results.len();
            }
            if !response.get("stats").map(Value::is_object).unwrap_or(false) {
                response["stats"] = json!({});
            }
            if let Some(stats) = response["stats"].as_object_mut() {
                stats.insert("geoBoost".into(), json!(true));
                stats.insert("geoBoostWindow".into(), json!(window));
            }
        }
        Ok(response)
    }
}

/// `Number.isInteger(result.index)` → the doc id.
fn integer_index(value: Option<&Value>) -> Option<i32> {
    let number = value?.as_f64()?;
    if number.is_finite() && number == number.trunc() {
        Some(number as i32)
    } else {
        None
    }
}

/// `(field, index)` cache key with a `field:index` label.
#[derive(Clone, PartialEq, Eq, Hash)]
struct LeafKey(String, usize);

impl std::fmt::Display for LeafKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.0, self.1)
    }
}

/// Drain up to `batch_size` queued leaf candidates whose `min_dist <= max_dist`.
fn drain_queue_within_cutoff<T>(queue: &mut VecDeque<Candidate<T>>, batch_size: usize, max_dist: Option<f64>) -> Vec<Candidate<T>> {
    let mut batch = Vec::with_capacity(batch_size.min(queue.len()));
    while batch.len() < batch_size {
        if let Some(limit) = max_dist {
            if queue.front().is_some_and(|c| c.min_dist > limit) {
                break;
            }
        }
        match queue.pop_front() {
            Some(item) => batch.push(item),
            None => break,
        }
    }
    batch
}

/// Prominence-distance score used by `geo.sort: "prominence"`.
/// Higher-prominence major POIs outrank tiny clinics slightly closer to the
/// city centroid, while falling back smoothly to pure distance ordering when
/// `prominence` is absent/zero.
fn prominence_score(prominence: f64, dist_meters: f64, scale_meters: f64) -> f64 {
    let base = if prominence.is_finite() && prominence > 0.0 { prominence } else { 0.0 }.max(0.01);
    base / (1.0 + dist_meters.max(0.0) / scale_meters.max(1.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prominence_score_ranks_major_hospital_above_closer_clinic_and_falls_back_to_distance() {
        let scale = (30_000.0_f64 * 0.25).clamp(2500.0, 7500.0);
        let st_thomas = prominence_score(0.23, 1102.0, scale);
        let until_soho = prominence_score(0.05, 809.0, scale);
        assert!(st_thomas > until_soho, "expected St Thomas ({st_thomas}) > Until SOHO ({until_soho})");

        // When prominence is absent/zero, falls back strictly to distance order.
        let closer_zero = prominence_score(0.0, 500.0, scale);
        let farther_zero = prominence_score(0.0, 1500.0, scale);
        assert!(closer_zero > farther_zero, "expected closer ({closer_zero}) > farther ({farther_zero})");
    }

    #[test]
    fn drain_queue_within_cutoff_stops_before_distant_leaves() {
        let mut q: VecDeque<Candidate<usize>> = [500.0, 1200.0, 2400.0, 5000.0, 9000.0]
            .into_iter()
            .enumerate()
            .map(|(item, min_dist)| Candidate { item, min_dist, geo_definite: false })
            .collect();
        let batch = drain_queue_within_cutoff(&mut q, 16, Some(2000.0));
        assert_eq!(batch.iter().map(|c| c.item).collect::<Vec<_>>(), vec![0, 1]);
        assert_eq!(q.len(), 3, "distant leaves must stay un-drained (not fetched)");
        assert_eq!(q.front().map(|c| c.item), Some(2));
    }
}
