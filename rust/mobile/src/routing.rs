//! HTTP range and offline routing over rfroutegraph-v1. Shared `Arc` cache
//! entries allow thread-safe read access to already-loaded segments for
//! PulseMesh validation without stalling the routing lane.
mod codec;
mod directions;
mod prefetch;
mod search;
use crate::io::{CancelToken, Source, DEFAULT_DISK_CACHE_BUDGET_BYTES};
use codec::{inflate, Cell, Edge, Geometry, Oriented, Overlay, Ptr, Root};
use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
type Result<T> = std::result::Result<T, String>;

/// Live observation matching `examples/osm-geo/clients/live_blend.js`.
#[derive(Clone, Copy, Debug)]
pub struct LiveState {
    pub closed: bool,
    pub factor: Option<f64>,
    pub speed_mps: Option<f64>,
    pub meters: Option<f64>,
    pub confidence: f64,
    pub observed_at_ms: Option<f64>,
    pub penalty_ds: u64,
}

impl LiveState {
    pub fn from_json(value: &Value) -> Option<Self> {
        if let Some(kmh) = value.as_f64().filter(|n| n.is_finite() && *n >= 0.0) {
            return Some(Self {
                closed: false,
                factor: None,
                speed_mps: Some(kmh / 3.6),
                meters: None,
                confidence: 1.0,
                observed_at_ms: None,
                penalty_ds: 0,
            });
        }
        let obj = value.as_object()?;
        if obj.get("closed").and_then(Value::as_bool) == Some(true) {
            return Some(Self {
                closed: true,
                factor: Some(f64::INFINITY),
                speed_mps: None,
                meters: None,
                confidence: 1.0,
                observed_at_ms: None,
                penalty_ds: 0,
            });
        }
        let factor = obj
            .get("factor")
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite() && *n > 0.0);
        let speed_mps = obj
            .get("speedMps")
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite() && *n > 0.0);
        if factor.is_none() && speed_mps.is_none() {
            return None;
        }
        let meters = obj
            .get("meters")
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite() && *n > 0.0);
        let confidence = obj
            .get("confidence")
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite())
            .map_or(1.0, |c| c.clamp(0.0, 1.0));
        let observed_at_ms = obj
            .get("observedAt")
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite());
        let penalty_ds = obj
            .get("penaltySeconds")
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite() && *n > 0.0)
            .map_or(0, |s| (s.min(600.0) * 10.0).round() as u64);
        Some(Self {
            closed: false,
            factor,
            speed_mps,
            meters,
            confidence,
            observed_at_ms,
            penalty_ds,
        })
    }
}

/// Compact edge descriptor passed directly from Routing to PulseMesh without
/// building/parsing/stripping `_meshEdges` JSON arrays.
#[derive(Clone)]
pub struct MeshEdge {
    pub leaf: u64,
    pub geom: u64,
    pub cell: (u64, u64),
    pub points: Vec<(f64, f64)>,
    pub meters: f64,
    pub freeflow_kmh: f64,
    pub road_class: String,
}

#[derive(Default)]
pub struct Routing {
    graph: Option<Arc<Graph>>,
    error: Option<String>,
    epoch: String,
    cache_dir: Option<String>,
    disk_budget: u64,
}

/// Lightweight read-only handle allowing the Mesh lane to validate peer-supplied
/// segments against already-loaded graph cells without blocking routing queries.
#[derive(Clone, Default)]
pub struct SegmentView(Option<Arc<Graph>>);

impl SegmentView {
    pub fn segment(&self, leaf: u64, geom: u64) -> Option<MeshEdge> {
        self.0.as_deref()?.segment_edge(leaf, geom)
    }
}

impl Routing {
    pub fn segment_view(&self) -> SegmentView {
        SegmentView(self.graph.clone())
    }

    pub fn epoch(&self) -> String {
        if self.epoch.is_empty() {
            self.graph
                .as_ref()
                .map(|g| g.root.hash.clone())
                .unwrap_or_default()
        } else {
            self.epoch.clone()
        }
    }

    fn current(&self) -> Result<&Arc<Graph>> {
        self.graph.as_ref().ok_or_else(|| {
            self.error
                .clone()
                .unwrap_or_else(|| "Routing unavailable".into())
        })
    }

    // Mesh metadata must never trigger a request for a peer-chosen cell.
    #[cfg(test)]
    pub fn segment(&self, leaf: u64, geom: u64) -> Option<Value> {
        let edge = self.graph.as_deref()?.segment_edge(leaf, geom)?;
        let (lat, lon) = {
            let graph = self.graph.as_deref()?;
            let leaf_u = usize::try_from(leaf).ok()?;
            let geom_u = u32::try_from(geom).ok()?;
            let cache = graph.cache.lock().unwrap_or_else(|e| e.into_inner());
            let g = cache.geometry.get(&leaf_u)?;
            let line = g.0.oriented(geom_u).ok()?;
            let (at, _) = along(line, 0.5);
            (at.lat_f64(), at.lon_f64())
        };
        Some(json!({
            "lat": lat, "lon": lon,
            "leaf": edge.leaf, "geomRef": edge.geom,
            "segment": format!("{}/{}/{}", edge.leaf, edge.geom >> 1, edge.geom & 1),
            "cellX": edge.cell.0, "cellY": edge.cell.1,
            "meters": edge.meters, "freeflowKmh": edge.freeflow_kmh,
            "roadClass": edge.road_class,
        }))
    }

    pub fn locate(&mut self, leaf_cell: u64, geom_ref: u64, ratio_q12: u16) -> Result<(f64, f64)> {
        let graph = self.current()?;
        let id: usize = leaf_cell.try_into().map_err(|_| "Invalid route leaf")?;
        let [a, b, c, d] = graph
            .root
            .leaves
            .get(id)
            .ok_or("Unknown route leaf")?
            .bounds;
        graph.begin(Point::from_f64((a + b) * 0.5 / 1e7, (c + d) * 0.5 / 1e7));
        let geom = graph.geometry(id)?;
        let points = geom.oriented(geom_ref.try_into().map_err(|_| "Invalid route geometry")?)?;
        let (result, _) = along(points, f64::from(ratio_q12.min(4095)) / 4095.);
        Ok((result.lat_f64(), result.lon_f64()))
    }

    pub fn route_with_live(
        &mut self,
        args: &Value,
        live: &FxHashMap<(u64, u64), LiveState>,
        cancel: Option<&CancelToken>,
    ) -> Result<(Value, Vec<MeshEdge>)> {
        let graph = self.current()?;
        graph.begin(Point::parse(&args["from"])?);
        graph.route(args, Some(live), false, cancel)
    }

    pub fn call(&mut self, method: &str, args: &Value) -> Result<Value> {
        self.call_with_cancel(method, args, None)
    }

    pub fn call_with_cancel(
        &mut self,
        method: &str,
        args: &Value,
        cancel: Option<&CancelToken>,
    ) -> Result<Value> {
        match method {
            "init" | "useRouteBase" => {
                if let Some(dir) = args["cacheDir"].as_str() {
                    self.cache_dir = if dir.is_empty() {
                        None
                    } else {
                        Some(dir.to_owned())
                    };
                }
                if let Some(budget) = args["diskCacheBudgetBytes"].as_u64() {
                    self.disk_budget = budget;
                } else if self.disk_budget == 0 {
                    self.disk_budget = DEFAULT_DISK_CACHE_BUDGET_BYTES;
                }
                let dataset = args["dataset"].as_str().unwrap_or("").trim().to_lowercase();
                self.epoch = if dataset.is_empty() {
                    String::new()
                } else {
                    hex::encode(Sha256::digest(format!("wayfind-dataset-v1:{dataset}")))
                };
                self.graph = None;
                self.error = None;
                let base = args["routeBase"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| "No route index configured".to_owned());
                let cache_dir = self.cache_dir.as_deref();
                let disk_budget = if self.disk_budget == 0 {
                    DEFAULT_DISK_CACHE_BUDGET_BYTES
                } else {
                    self.disk_budget
                };
                match base.and_then(|base| {
                    Graph::open(base, args["routeProfile"].as_str(), cache_dir, disk_budget)
                }) {
                    Ok(graph) => {
                        // Segment numbers depend on this shared layout. Do not
                        // carry mesh observations between modes or graph versions.
                        if graph.shared {
                            self.epoch = graph.root.hash.clone();
                        }
                        let response = graph.info();
                        self.graph = Some(Arc::new(graph));
                        Ok(response)
                    }
                    Err(error) => {
                        self.error = Some(error.clone());
                        Ok(
                            json!({"routing":false,"routingError":error,"profile":"","routeBounds":null}),
                        )
                    }
                }
            }
            "regionFiles" => Ok(Graph::open(
                args["baseUrl"].as_str().ok_or("Missing baseUrl")?,
                args["routeProfile"].as_str(),
                self.cache_dir.as_deref(),
                self.disk_budget,
            )?
            .files()),
            "locate" => {
                let (lat, lon) = self.locate(
                    args["leafCell"].as_u64().ok_or("Missing leafCell")?,
                    args["geomRef"].as_u64().ok_or("Missing geomRef")?,
                    args["ratioQ12"].as_u64().unwrap_or(0).min(4095) as u16,
                )?;
                Ok(json!({"lat":lat,"lon":lon}))
            }
            "route" | "snap" => {
                let graph = self.current()?;
                graph.begin(Point::parse(if method == "route" {
                    &args["from"]
                } else {
                    args
                })?);
                if method == "route" {
                    let (mut value, _) = graph.route(args, None, true, cancel)?;
                    if value["primary"].is_object() {
                        // Already included for direct Routing::call callers.
                        let _ = &mut value;
                    }
                    Ok(value)
                } else {
                    graph.snap(args, cancel)
                }
            }
            _ => Err(format!("Unknown routing method {method}")),
        }
    }
}

#[derive(Clone, Copy)]
enum CacheEntry {
    Cell(usize),
    Geom(usize),
    Overlay((usize, usize, usize)),
}

#[derive(Default)]
struct Cache {
    expansions: search::Expansions,
    pending: FxHashMap<[u8; 32], Vec<u8>>,
    cells: FxHashMap<usize, (Arc<Cell>, usize, u64)>,
    geometry: FxHashMap<usize, (Arc<Geometry>, usize, u64)>,
    overlays: FxHashMap<(usize, usize, usize), (Arc<Overlay>, usize, u64)>,
    lru: BTreeMap<u64, CacheEntry>,
    tick: u64,
    predictor: Vec<u32>,
    names: Option<Arc<Vec<String>>>,
    decoded_bytes: usize,
    requests: usize,
    bytes: usize,
}

impl Cache {
    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    fn touch_cell(&mut self, id: usize) -> Option<Arc<Cell>> {
        let old = self.cells.get(&id)?.2;
        let t = self.next_tick();
        self.lru.remove(&old);
        self.lru.insert(t, CacheEntry::Cell(id));
        let entry = self.cells.get_mut(&id)?;
        entry.2 = t;
        Some(entry.0.clone())
    }

    fn insert_cell(&mut self, id: usize, cell: Arc<Cell>, raw_bytes: usize) {
        if let Some((_, prev_bytes, prev_tick)) = self.cells.remove(&id) {
            self.lru.remove(&prev_tick);
            self.decoded_bytes = self.decoded_bytes.saturating_sub(prev_bytes);
        }
        let t = self.next_tick();
        self.lru.insert(t, CacheEntry::Cell(id));
        self.cells.insert(id, (cell, raw_bytes, t));
        self.decoded_bytes = self.decoded_bytes.saturating_add(raw_bytes);
    }

    fn touch_geom(&mut self, id: usize) -> Option<Arc<Geometry>> {
        let old = self.geometry.get(&id)?.2;
        let t = self.next_tick();
        self.lru.remove(&old);
        self.lru.insert(t, CacheEntry::Geom(id));
        let entry = self.geometry.get_mut(&id)?;
        entry.2 = t;
        Some(entry.0.clone())
    }

    fn insert_geom(&mut self, id: usize, geom: Arc<Geometry>, raw_bytes: usize) {
        if let Some((_, prev_bytes, prev_tick)) = self.geometry.remove(&id) {
            self.lru.remove(&prev_tick);
            self.decoded_bytes = self.decoded_bytes.saturating_sub(prev_bytes);
        }
        let t = self.next_tick();
        self.lru.insert(t, CacheEntry::Geom(id));
        self.geometry.insert(id, (geom, raw_bytes, t));
        self.decoded_bytes = self.decoded_bytes.saturating_add(raw_bytes);
    }

    fn touch_overlay(&mut self, key: (usize, usize, usize)) -> Option<Arc<Overlay>> {
        let old = self.overlays.get(&key)?.2;
        let t = self.next_tick();
        self.lru.remove(&old);
        self.lru.insert(t, CacheEntry::Overlay(key));
        let entry = self.overlays.get_mut(&key)?;
        entry.2 = t;
        Some(entry.0.clone())
    }

    fn insert_overlay(
        &mut self,
        key: (usize, usize, usize),
        overlay: Arc<Overlay>,
        raw_bytes: usize,
    ) {
        if let Some((_, prev_bytes, prev_tick)) = self.overlays.remove(&key) {
            self.lru.remove(&prev_tick);
            self.decoded_bytes = self.decoded_bytes.saturating_sub(prev_bytes);
        }
        let t = self.next_tick();
        self.lru.insert(t, CacheEntry::Overlay(key));
        self.overlays.insert(key, (overlay, raw_bytes, t));
        self.decoded_bytes = self.decoded_bytes.saturating_add(raw_bytes);
    }

    fn evict_to(&mut self, target_bytes: usize) {
        // Reconcile tracked byte count against live entries before evicting so
        // artificial or drifted counters never purge retained nearby cells.
        let tracked = self.cells.values().map(|v| v.1).sum::<usize>()
            + self.geometry.values().map(|v| v.1).sum::<usize>()
            + self.overlays.values().map(|v| v.1).sum::<usize>();
        self.decoded_bytes = tracked;
        while self.decoded_bytes > target_bytes {
            let Some((&oldest_tick, &entry)) = self.lru.iter().next() else {
                break;
            };
            self.lru.remove(&oldest_tick);
            let freed = match entry {
                CacheEntry::Cell(id) => self.cells.remove(&id).map_or(0, |v| v.1),
                CacheEntry::Geom(id) => self.geometry.remove(&id).map_or(0, |v| v.1),
                CacheEntry::Overlay(key) => self.overlays.remove(&key).map_or(0, |v| v.1),
            };
            self.decoded_bytes = self.decoded_bytes.saturating_sub(freed);
        }
    }
}

struct Graph {
    remote: bool,
    source: Source,
    root: Root,
    manifest: Value,
    shared: bool,
    cache: Mutex<Cache>,
}

impl Graph {
    fn open(
        base: &str,
        profile: Option<&str>,
        cache_dir: Option<&str>,
        disk_budget: u64,
    ) -> Result<Self> {
        let mut source = Source::new(base)?;
        if let Some(dir) = cache_dir.filter(|d| !d.is_empty()) {
            source = source.with_disk_cache(dir, disk_budget);
        }
        let manifest: Value = serde_json::from_slice(&source.read("manifest.json", None)?)
            .map_err(|e| e.to_string())?;
        let shared = manifest["format"] == "rfroute-multi-v1";
        let manifest = if shared {
            let mode = profile.ok_or("Shared graph requires routeProfile")?;
            if !matches!(mode, "car" | "bike" | "foot")
                || manifest["profiles"][mode]["profile"] != mode
            {
                return Err("Unavailable routing profile".into());
            }
            manifest["profiles"][mode].clone()
        } else {
            manifest
        };
        let path = manifest["root"].as_str().ok_or("Missing route root")?;
        let root = Root::read(&inflate(&source.read_immutable(path, None)?, None)?)?;
        if profile.is_some_and(|p| p != root.profile) {
            return Err("Wrong routing profile".into());
        }
        Ok(Self {
            shared,
            remote: source.is_remote(),
            source,
            manifest,
            root,
            cache: Mutex::default(),
        })
    }

    fn segment_edge(&self, leaf: u64, geom: u64) -> Option<MeshEdge> {
        let leaf_u = usize::try_from(leaf).ok()?;
        let geom_u = u32::try_from(geom).ok()?;
        let (edge_dm, edge_cost, edge_class, points) = {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            let cell = &cache.cells.get(&leaf_u)?.0;
            let edge = cell.edges.iter().find(|e| e.geom == geom_u)?;
            let line = cache.geometry.get(&leaf_u)?.0.oriented(geom_u).ok()?;
            let step = line.len().div_ceil(256).max(1);
            let pts: Vec<(f64, f64)> = line
                .iter()
                .enumerate()
                .filter(|(i, _)| i % step == 0 || i + 1 == line.len())
                .map(|(_, p)| (p.lat_f64(), p.lon_f64()))
                .collect();
            (edge.dm, edge.cost, edge.class, pts)
        };
        let cell_xy = self.leaf_topic_cell(leaf_u);
        Some(MeshEdge {
            leaf,
            geom,
            cell: cell_xy,
            points,
            meters: f64::from(edge_dm) / 10.0,
            freeflow_kmh: if edge_cost > 0 {
                f64::from(edge_dm) * 3.6 / f64::from(edge_cost)
            } else {
                0.0
            },
            road_class: self
                .root
                .classes
                .get(edge_class as usize)
                .cloned()
                .unwrap_or_default(),
        })
    }

    fn leaf_topic_cell(&self, leaf: usize) -> (u64, u64) {
        let [south, north, west, east] = self.root.leaves[leaf].bounds;
        let x = (((east + west) / 2e7 + 180.) / 360. * 32768.)
            .floor()
            .clamp(0., 32767.) as u64;
        let y = ((1. - ((south + north) / 2e7).to_radians().tan().asinh() / std::f64::consts::PI)
            * 16384.)
            .floor()
            .clamp(0., 32767.) as u64;
        (x, y)
    }

    fn files(&self) -> Value {
        let mut files = vec!["manifest.json", self.manifest["root"].as_str().unwrap()];
        if !self.root.names.is_empty() {
            files.push(&self.root.names)
        }
        files.extend(self.root.shards.iter().flatten().map(String::as_str));
        json!({"files":files,"profile":self.root.profile,"nodes":self.root.count,"leaves":self.root.leaves.len()})
    }

    fn info(&self) -> Value {
        let mut limits = self.root.leaves[0].bounds;
        let mut cells = Vec::new();
        for leaf in &self.root.leaves {
            for (i, value) in leaf.bounds.into_iter().enumerate() {
                limits[i] = if i % 2 == 0 {
                    limits[i].min(value)
                } else {
                    limits[i].max(value)
                };
                cells.push(value / 1e7);
            }
        }
        json!({"routing":true,"routingError":null,"profile":self.root.profile,
            "routeBounds":{"minLat":limits[0]/1e7,"maxLat":limits[1]/1e7,"minLon":limits[2]/1e7,"maxLon":limits[3]/1e7,"cells":cells}})
    }

    fn begin(&self, origin: Point) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if cache.decoded_bytes > 16 << 20 {
            // Re-touch the closest few cells so the active area survives LRU
            // eviction during long trips.
            let mut nearby: Vec<_> = cache
                .cells
                .keys()
                .map(|&id| {
                    let [a, b, c, d] = self.root.leaves[id].bounds;
                    let clamped = Point::from_i64(
                        i64::from(origin.0[0]).clamp(a as i64, b as i64),
                        i64::from(origin.0[1]).clamp(c as i64, d as i64),
                    )
                    .unwrap_or(origin);
                    (id, origin.distance(clamped))
                })
                .collect();
            nearby.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
            let keep: Vec<usize> = nearby.into_iter().take(8).map(|(id, _)| id).collect();
            for id in keep {
                let _ = cache.touch_cell(id);
                if cache.geometry.contains_key(&id) {
                    let _ = cache.touch_geom(id);
                }
            }
            cache.evict_to(10 << 20);
        }
        cache.pending.clear();
        cache.requests = 0;
        cache.bytes = 0;
    }

    fn read(&self, p: Ptr) -> Result<Vec<u8>> {
        let path = self.root.path(&p)?;
        let pending = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending
            .remove(&p.hash);
        let data = if let Some(member) = pending {
            member
        } else {
            let bytes = self
                .source
                .read_immutable(path, Some((p.offset, p.length.into())))?;
            let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.requests += 1;
            cache.bytes += bytes.len();
            bytes
        };
        if Sha256::digest(&data)[..] != p.hash {
            return Err(format!(
                "Route graph checksum mismatch at {path}:{}",
                p.offset
            ));
        }
        inflate(&data, Some(p.raw))
    }

    fn names(&self) -> Result<Arc<Vec<String>>> {
        if let Some(n) = &self.cache.lock().unwrap_or_else(|e| e.into_inner()).names {
            return Ok(n.clone());
        }
        let name = &self.root.names;
        if name.is_empty() {
            return Ok(Arc::new(Vec::new()));
        }
        let data = self.source.read_immutable(name, None)?;
        let names: Vec<String> =
            serde_json::from_slice(&inflate(&data, None)?).map_err(|e| e.to_string())?;
        let result = Arc::new(names);
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.names = Some(result.clone());
        cache.requests += 1;
        cache.bytes += data.len();
        Ok(result)
    }

    fn cell(&self, id: usize) -> Result<Arc<Cell>> {
        if let Some(c) = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .touch_cell(id)
        {
            return Ok(c);
        }
        let leaf = self.root.leaves.get(id).ok_or("Unknown route cell")?;
        let p = leaf.cell;
        let raw = self.read(p)?;
        let raw_len = raw.len();
        let (cell, geometry) = Cell::read(&raw, id, &self.root)?;
        let result = Arc::new(cell);
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lines) = geometry {
            cache.insert_geom(id, Arc::new(lines), 0);
        }
        cache.insert_cell(id, result.clone(), raw_len);
        Ok(result)
    }

    fn geometry(&self, id: usize) -> Result<Arc<Geometry>> {
        if let Some(g) = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .touch_geom(id)
        {
            return Ok(g);
        }
        let leaf = self.root.leaves.get(id).ok_or("Unknown geometry cell")?;
        let p = leaf.geom;
        if leaf.cell == p {
            self.cell(id)?;
            return self
                .cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .touch_geom(id)
                .ok_or_else(|| "Missing compact geometry".into());
        }
        let raw = self.read(p)?;
        let raw_len = raw.len();
        let result = Arc::new(Geometry::read(&raw, id, &self.root.profile)?);
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert_geom(id, result.clone(), raw_len);
        Ok(result)
    }

    fn overlay(&self, level: usize, leaf: usize, bucket: usize) -> Result<Arc<Overlay>> {
        let top = level == self.root.spans.len();
        let id = if top && !self.root.sliced {
            0
        } else {
            leaf / self.root.spans[level.min(self.root.spans.len() - 1)]
        };
        let key = (level, id, bucket);
        if let Some(o) = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .touch_overlay(key)
        {
            return Ok(o);
        }
        let p = self.root.overlays[level - 1]
            .get(id)
            .and_then(|v| v.get(bucket))
            .ok_or("Unknown route overlay")?;
        let raw = self.read(*p)?;
        let raw_len = raw.len();
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let overlay = Overlay::read(&raw, top && self.root.sliced, self.root.count, &mut cache.predictor)?;
        let result = Arc::new(overlay);
        cache.insert_overlay(key, result.clone(), raw_len);
        Ok(result)
    }
}

const RAD: f64 = std::f64::consts::PI / 180. / 1e7;
const M: f64 = 6371008.7714 * RAD;

/// Compact 8-byte WGS84 coordinate scaled by 1e7 (`i32` fits ±214.7°).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Point([i32; 2]);

impl Point {
    #[inline]
    fn from_i64(lat: i64, lon: i64) -> Result<Self> {
        if lat.abs() > 900_000_000 || lon.abs() > 1_800_000_000 {
            return Err("Invalid route coordinate".into());
        }
        Ok(Self([lat as i32, lon as i32]))
    }
    #[inline]
    fn from_f64(lat: f64, lon: f64) -> Self {
        Self([(lat * 1e7).round() as i32, (lon * 1e7).round() as i32])
    }
    #[inline]
    fn lat_f64(self) -> f64 {
        f64::from(self.0[0]) / 1e7
    }
    #[inline]
    fn lon_f64(self) -> f64 {
        f64::from(self.0[1]) / 1e7
    }
    #[inline]
    fn parse(v: &Value) -> Result<Self> {
        let lat = v["lat"].as_f64().ok_or("Missing latitude")?;
        let lon = v["lon"]
            .as_f64()
            .or_else(|| v["lng"].as_f64())
            .ok_or("Missing longitude")?;
        if !lat.is_finite() || !lon.is_finite() || lat.abs() > 90. || lon.abs() > 180. {
            return Err("Invalid route coordinate".into());
        }
        Ok(Self::from_f64(lat, lon))
    }
    #[inline]
    fn array(self) -> [f64; 2] {
        [self.lat_f64(), self.lon_f64()]
    }
    #[inline]
    fn cos(self) -> f64 {
        (f64::from(self.0[0]) * RAD).cos().max(0.05)
    }
    #[inline]
    fn meters(self, b: Self, cos: f64) -> f64 {
        let dy = f64::from(self.0[0]) - f64::from(b.0[0]);
        let dx = (f64::from(self.0[1]) - f64::from(b.0[1])) * cos;
        M * dy.hypot(dx)
    }
    #[inline]
    fn bearing(self, b: Self, cos: f64) -> f64 {
        let dy = f64::from(b.0[0]) - f64::from(self.0[0]);
        let dx = (f64::from(b.0[1]) - f64::from(self.0[1])) * cos;
        dx.atan2(dy).to_degrees().rem_euclid(360.)
    }
    #[inline]
    fn interpolate(self, b: Self, t: f64) -> Self {
        let lat = f64::from(self.0[0]) + (f64::from(b.0[0]) - f64::from(self.0[0])) * t;
        let lon = f64::from(self.0[1]) + (f64::from(b.0[1]) - f64::from(self.0[1])) * t;
        Self([lat.round() as i32, lon.round() as i32])
    }
    #[inline]
    fn distance(self, b: Self) -> f64 {
        let y0 = f64::from(self.0[0]);
        let x0 = f64::from(self.0[1]);
        let y1 = f64::from(b.0[0]);
        let x1 = f64::from(b.0[1]);
        let chord = ((y0 - y1) * RAD / 2.).sin().powi(2)
            + (y0 * RAD).cos() * (y1 * RAD).cos() * ((x0 - x1) * RAD / 2.).sin().powi(2);
        2. * 6371008.7714 * chord.sqrt().min(1.).asin()
    }
}

fn along(points: Oriented<'_>, ratio: f64) -> (Point, f64) {
    let cos = points[0].cos();
    let mut total = 0.0;
    for i in 1..points.len() {
        total += points[i - 1].meters(points[i], cos);
    }
    let mut target = total * ratio;
    for i in 1..points.len() {
        let a = points[i - 1];
        let b = points[i];
        let span = a.meters(b, cos);
        if target <= span && span > 0. {
            return (a.interpolate(b, target / span), a.bearing(b, cos));
        }
        target -= span;
    }
    (points.last().unwrap(), 0.)
}

fn segment_id(leaf: usize, geom: u32) -> String {
    format!("{}/{}/{}", leaf, geom >> 1, geom & 1)
}

#[derive(Clone, Copy)]
struct Raw {
    leaf: usize,
    edge: usize,
}

#[derive(Clone)]
struct Snap {
    raw: Raw,
    edge: Edge,
    at: Point,
    meters: f64,
    extra: f64,
    ratio: f64,
    bearing: f64,
    segment: usize,
}

impl Snap {
    fn info(&self) -> Value {
        json!({"snapped":{"lat":self.at.lat_f64(),"lon":self.at.lon_f64()},"snapDistanceMeters":(self.meters*10.).round()/10.})
    }
}

impl Graph {
    fn candidates(&self, p: Point) -> Vec<usize> {
        let mut leaves: Vec<_> = self
            .root
            .leaves
            .iter()
            .enumerate()
            .map(|(id, l)| {
                let [a, b, c, d] = l.bounds;
                let clamped = Point::from_i64(
                    i64::from(p.0[0]).clamp(a as i64, b as i64),
                    i64::from(p.0[1]).clamp(c as i64, d as i64),
                )
                .unwrap_or(p);
                (id, p.distance(clamped))
            })
            .collect();
        leaves.sort_by(|a, b| a.1.total_cmp(&b.1));
        let limit = leaves[0].1 + 2000.;
        leaves
            .into_iter()
            .take(4)
            .take_while(|(_, d)| *d <= limit)
            .map(|(i, _)| i)
            .collect()
    }

    fn matches(&self, p: Point, leaves: &[usize]) -> Result<Vec<Snap>> {
        let mut matches = Vec::new();
        let cos = p.cos();
        let p_lat = f64::from(p.0[0]);
        let p_lon = f64::from(p.0[1]);
        for &leaf in leaves {
            let cell = self.cell(leaf)?;
            let geom = self.geometry(leaf)?;
            for (index, e) in cell.edges.iter().enumerate() {
                let line = geom.oriented(e.geom)?;
                let mut length = 0.;
                let mut best = f64::INFINITY;
                let mut dist_along = 0.;
                let mut at = p;
                let mut bearing = 0.;
                let mut segment = 0;
                for j in 1..line.len() {
                    let a = line[j - 1];
                    let b = line[j];
                    let x = (f64::from(a.0[1]) - p_lon) * cos;
                    let y = f64::from(a.0[0]) - p_lat;
                    let dx = (f64::from(b.0[1]) - f64::from(a.0[1])) * cos;
                    let dy = f64::from(b.0[0]) - f64::from(a.0[0]);
                    let sq = dx * dx + dy * dy;
                    let t = if sq > 0. {
                        (-(x * dx + y * dy) / sq).clamp(0., 1.)
                    } else {
                        0.
                    };
                    let dist = (x + t * dx).hypot(y + t * dy) * M;
                    if dist < best {
                        best = dist;
                        dist_along = length + t * sq.sqrt();
                        at = a.interpolate(b, t);
                        bearing = a.bearing(b, cos);
                        segment = j - 1;
                    }
                    length += sq.sqrt();
                }
                if best <= 250. {
                    matches.push(Snap {
                        raw: Raw { leaf, edge: index },
                        edge: *e,
                        at,
                        meters: best,
                        extra: 0.,
                        ratio: if length == 0. { 0. } else { dist_along / length },
                        bearing,
                        segment,
                    });
                }
            }
        }
        matches.sort_by(|a, b| {
            a.meters
                .total_cmp(&b.meters)
                .then(a.raw.edge.cmp(&b.raw.edge))
        });
        matches.truncate(64);
        let best = matches
            .first()
            .ok_or("No routable road within 250m")?
            .meters;
        for hit in &mut matches {
            hit.extra = hit.meters - best;
        }
        Ok(matches)
    }

    fn snap(&self, args: &Value, cancel: Option<&CancelToken>) -> Result<Value> {
        let p = Point::parse(args)?;
        let leaves = self.candidates(p);
        self.prefetch_cells(leaves.iter().copied(), true, cancel)?;
        let mut hits = self.matches(p, &leaves)?;
        let hit = hits.remove(0);
        let e = &hit.edge;
        let geom = self.geometry(hit.raw.leaf)?;
        let points = geom.oriented(e.geom)?;
        Ok(self.describe(
            hit.raw.leaf,
            e,
            points,
            hit.at,
            hit.meters,
            hit.ratio,
            hit.bearing,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn describe(
        &self,
        leaf: usize,
        e: &Edge,
        points: Oriented<'_>,
        at: Point,
        meters: f64,
        ratio: f64,
        bearing: f64,
    ) -> Value {
        let [lat, lon] = at.array();
        let geometry: Vec<_> = points.iter().map(Point::array).collect();
        let (x, y) = self.leaf_topic_cell(leaf);
        json!({"lat":lat,"lon":lon,"distMeters":meters,"leaf":leaf,"cellX":x,"cellY":y,
            "segment":segment_id(leaf,e.geom),"leafCell":leaf,"geomRef":e.geom,"ratio":ratio,"bearingDeg":bearing,
            "meters":f64::from(e.dm)/10.,"geometry":geometry,"roadClass":self.root.classes.get(e.class as usize),
            "freeflowKmh":if e.cost>0{f64::from(e.dm)*3.6/f64::from(e.cost)}else{0.}})
    }
}

#[cfg(test)]
mod tests;
