//! HTTP range and offline routing over rfroutegraph-v1. One graph per
//! mobile worker. All cell, geometry and overlay members are checksummed.
mod codec;
mod directions;
mod prefetch;
mod search;
use crate::io::Source;
use codec::{inflate, Cell, Edge, Geometry, Overlay, Ptr, Root};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{cell::RefCell, collections::HashMap, rc::Rc};
type Result<T> = std::result::Result<T, String>;

#[derive(Default)]
pub struct Routing {
    graph: Option<Graph>,
    error: Option<String>,
    epoch: String,
}
impl Routing {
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
    fn current(&self) -> Result<&Graph> {
        self.graph.as_ref().ok_or_else(|| {
            self.error
                .clone()
                .unwrap_or_else(|| "Routing unavailable".into())
        })
    }
    // Mesh metadata must never trigger a request for a peer-chosen cell.
    pub fn segment(&self, leaf: u64, geom: u64) -> Option<Value> {
        let graph = self.graph.as_ref()?;
        let leaf = usize::try_from(leaf).ok()?;
        let geom = u32::try_from(geom).ok()?;
        let cache = graph.cache.borrow();
        let edge = cache
            .cells
            .get(&leaf)?
            .edges
            .iter()
            .find(|e| e.geom == geom)?;
        let line = cache.geometry.get(&leaf)?.oriented(geom).ok()?;
        let (at, bearing) = along(&line, 0.5);
        Some(graph.describe(leaf, edge, line, at, 0., 0.5, bearing))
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
        graph.begin(Point((a + b) * 0.5, (c + d) * 0.5));
        let geom = graph.geometry(id)?;
        let points = geom.oriented(geom_ref.try_into().map_err(|_| "Invalid route geometry")?)?;
        let (result, _) = along(&points, f64::from(ratio_q12.min(4095)) / 4095.);
        Ok((result.0 / 1e7, result.1 / 1e7))
    }
    pub fn call(&mut self, method: &str, args: &Value) -> Result<Value> {
        match method {
            "init" | "useRouteBase" => {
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
                match base.and_then(|base| Graph::open(base, args["routeProfile"].as_str())) {
                    Ok(graph) => {
                        // Segment numbers depend on this shared layout. Do not
                        // carry mesh observations between modes or graph versions.
                        if graph.shared {
                            self.epoch = graph.root.hash.clone();
                        }
                        let response = graph.info();
                        self.graph = Some(graph);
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
                    graph.route(args)
                } else {
                    graph.snap(args)
                }
            }
            _ => Err(format!("Unknown routing method {method}")),
        }
    }
}

#[derive(Default)]
struct Cache {
    expansions: search::Expansions,
    pending: HashMap<[u8; 32], Vec<u8>>,
    cells: HashMap<usize, Rc<Cell>>,
    geometry: HashMap<usize, Rc<Geometry>>,
    overlays: HashMap<(usize, usize, usize), Rc<Overlay>>,
    names: Option<Rc<Vec<String>>>,
    decoded_bytes: usize,
    requests: usize,
    bytes: usize,
}
struct Graph {
    remote: bool,
    source: Source,
    root: Root,
    manifest: Value,
    shared: bool,
    cache: RefCell<Cache>,
}
impl Graph {
    fn open(base: &str, profile: Option<&str>) -> Result<Self> {
        let source = Source::new(base)?;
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
        let root = Root::read(&inflate(&source.read(path, None)?, None)?)?;
        if profile.is_some_and(|p| p != root.profile) {
            return Err("Wrong routing profile".into());
        }
        Ok(Self {
            shared,
            remote: base.starts_with("http://") || base.starts_with("https://"),
            source,
            manifest,
            root,
            cache: RefCell::default(),
        })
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
        let mut cache = self.cache.borrow_mut();
        if cache.decoded_bytes > 16 << 20 {
            // A long trip can touch many overlays. Preserve nearby road
            // data so the next GPS fix can use cached mesh segments, and
            // leave headroom for the next query's destination and overlays.
            let mut nearby: Vec<_> = cache
                .cells
                .keys()
                .map(|&id| {
                    let [a, b, c, d] = self.root.leaves[id].bounds;
                    (
                        id,
                        origin.distance(Point(origin.0.clamp(a, b), origin.1.clamp(c, d))),
                    )
                })
                .collect();
            nearby.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
            let mut retained = Cache {
                // IDs remain valid across a decoded-cell eviction. Expansion
                // entries are bounded separately and never retain cell Rc's.
                expansions: std::mem::take(&mut cache.expansions),
                names: cache.names.take(),
                ..Cache::default()
            };
            for (id, _) in nearby {
                let leaf = &self.root.leaves[id];
                let size = leaf.cell.raw as usize
                    + if leaf.cell != leaf.geom && cache.geometry.contains_key(&id) {
                        leaf.geom.raw as usize
                    } else {
                        0
                    };
                if size > (10 << 20) - retained.decoded_bytes {
                    continue;
                }
                retained.decoded_bytes += size;
                retained.cells.insert(id, cache.cells.remove(&id).unwrap());
                if let Some(lines) = cache.geometry.remove(&id) {
                    retained.geometry.insert(id, lines);
                }
            }
            *cache = retained;
        }
        cache.pending.clear();
        cache.requests = 0;
        cache.bytes = 0;
    }
    fn read(&self, p: Ptr) -> Result<Vec<u8>> {
        let path = self.root.path(&p)?;
        let pending = self.cache.borrow_mut().pending.remove(&p.hash);
        let data = if let Some(member) = pending {
            member
        } else {
            let bytes = self.source.read(path, Some((p.offset, p.length.into())))?;
            let mut cache = self.cache.borrow_mut();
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
        let raw = inflate(&data, Some(p.raw))?;
        let mut cache = self.cache.borrow_mut();
        cache.decoded_bytes = cache.decoded_bytes.saturating_add(raw.len());
        Ok(raw)
    }
    fn names(&self) -> Result<Rc<Vec<String>>> {
        if let Some(n) = &self.cache.borrow().names {
            return Ok(n.clone());
        }
        let name = &self.root.names;
        if name.is_empty() {
            return Ok(Rc::new(Vec::new()));
        }
        let data = self.source.read(name, None)?;
        let names: Vec<String> =
            serde_json::from_slice(&inflate(&data, None)?).map_err(|e| e.to_string())?;
        let result = Rc::new(names);
        let mut cache = self.cache.borrow_mut();
        cache.names = Some(result.clone());
        cache.requests += 1;
        cache.bytes += data.len();
        Ok(result)
    }
    fn cell(&self, id: usize) -> Result<Rc<Cell>> {
        if let Some(c) = self.cache.borrow().cells.get(&id) {
            return Ok(c.clone());
        }
        let p = self.root.leaves.get(id).ok_or("Unknown route cell")?.cell;
        let (cell, geometry) = Cell::read(&self.read(p)?, id, &self.root)?;
        let result = Rc::new(cell);
        let mut cache = self.cache.borrow_mut();
        if let Some(lines) = geometry {
            cache.geometry.insert(id, Rc::new(lines));
        }
        cache.cells.insert(id, result.clone());
        Ok(result)
    }
    fn geometry(&self, id: usize) -> Result<Rc<Geometry>> {
        if let Some(c) = self.cache.borrow().geometry.get(&id) {
            return Ok(c.clone());
        }
        let p = self
            .root
            .leaves
            .get(id)
            .ok_or("Unknown geometry cell")?
            .geom;
        if self.root.leaves[id].cell == p {
            self.cell(id)?;
            return self
                .cache
                .borrow()
                .geometry
                .get(&id)
                .cloned()
                .ok_or_else(|| "Missing compact geometry".into());
        }
        let result = Rc::new(Geometry::read(&self.read(p)?, id, &self.root.profile)?);
        self.cache.borrow_mut().geometry.insert(id, result.clone());
        Ok(result)
    }
    fn overlay(&self, level: usize, leaf: usize, bucket: usize) -> Result<Rc<Overlay>> {
        let top = level == self.root.spans.len();
        let id = if top && !self.root.sliced {
            0
        } else {
            leaf / self.root.spans[level.min(self.root.spans.len() - 1)]
        };
        let key = (level, id, bucket);
        if let Some(c) = self.cache.borrow().overlays.get(&key) {
            return Ok(c.clone());
        }
        let p = self.root.overlays[level - 1]
            .get(id)
            .and_then(|v| v.get(bucket))
            .ok_or("Unknown route overlay")?;
        let result = Rc::new(Overlay::read(
            &self.read(*p)?,
            top && self.root.sliced,
            self.root.count,
        )?);
        self.cache.borrow_mut().overlays.insert(key, result.clone());
        Ok(result)
    }
}

const RAD: f64 = std::f64::consts::PI / 180. / 1e7;
const M: f64 = 6371008.7714 * RAD;
#[derive(Clone, Copy, PartialEq, Debug)]
struct Point(f64, f64);
impl Point {
    fn parse(v: &Value) -> Result<Self> {
        let lat = v["lat"].as_f64().ok_or("Missing latitude")?;
        let lon = v["lon"]
            .as_f64()
            .or_else(|| v["lng"].as_f64())
            .ok_or("Missing longitude")?;
        if lat.abs() > 90. || lon.abs() > 180. {
            return Err("Invalid route coordinate".into());
        }
        Ok(Self((lat * 1e7).round(), (lon * 1e7).round()))
    }
    fn array(self) -> [f64; 2] {
        [self.0 / 1e7, self.1 / 1e7]
    }
    fn cos(self) -> f64 {
        (self.0 * RAD).cos().max(0.05)
    }
    fn meters(self, b: Self, cos: f64) -> f64 {
        M * (self.0 - b.0).hypot((self.1 - b.1) * cos)
    }
    fn bearing(self, b: Self, cos: f64) -> f64 {
        ((b.1 - self.1) * cos)
            .atan2(b.0 - self.0)
            .to_degrees()
            .rem_euclid(360.)
    }
    fn interpolate(self, b: Self, t: f64) -> Self {
        Self(self.0 + (b.0 - self.0) * t, self.1 + (b.1 - self.1) * t)
    }
    fn distance(self, b: Self) -> f64 {
        let chord = ((self.0 - b.0) * RAD / 2.).sin().powi(2)
            + (self.0 * RAD).cos() * (b.0 * RAD).cos() * ((self.1 - b.1) * RAD / 2.).sin().powi(2);
        2. * 6371008.7714 * chord.sqrt().min(1.).asin()
    }
}
fn along(points: &[Point], ratio: f64) -> (Point, f64) {
    let cos = points[0].cos();
    let distance = |p: &[Point]| p[0].meters(p[1], cos);
    let mut target = points.windows(2).map(distance).sum::<f64>() * ratio;
    for pair in points.windows(2) {
        let span = distance(pair);
        if target <= span && span > 0. {
            return (
                pair[0].interpolate(pair[1], target / span),
                pair[0].bearing(pair[1], cos),
            );
        }
        target -= span;
    }
    (*points.last().unwrap(), 0.)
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
        json!({"snapped":{"lat":self.at.0/1e7,"lon":self.at.1/1e7},"snapDistanceMeters":(self.meters*10.).round()/10.})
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
                (id, p.distance(Point(p.0.clamp(a, b), p.1.clamp(c, d))))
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
        for &leaf in leaves {
            let cell = self.cell(leaf)?;
            let geom = self.geometry(leaf)?;
            for (index, e) in cell.edges.iter().enumerate() {
                let line = geom.points(e.geom)?;
                let mut length = 0.;
                let mut best = f64::INFINITY;
                let mut along = 0.;
                let mut at = p;
                let mut bearing = 0.;
                let mut segment = 0;
                for j in 1..line.len() {
                    let (a, b) = if e.geom & 1 == 0 {
                        (line[j - 1], line[j])
                    } else {
                        (line[line.len() - j], line[line.len() - 1 - j])
                    };
                    let (x, y) = ((a.1 - p.1) * cos, a.0 - p.0);
                    let (dx, dy) = ((b.1 - a.1) * cos, b.0 - a.0);
                    let sq = dx * dx + dy * dy;
                    let t = if sq > 0. {
                        (-(x * dx + y * dy) / sq).clamp(0., 1.)
                    } else {
                        0.
                    };
                    let dist = (x + t * dx).hypot(y + t * dy) * M;
                    if dist < best {
                        best = dist;
                        along = length + t * sq.sqrt();
                        at = a.interpolate(b, t);
                        bearing = a.bearing(b, cos);
                        segment = j - 1;
                    }
                    length += sq.sqrt();
                }
                if best <= 250. {
                    matches.push(Snap {
                        raw: Raw { leaf, edge: index },
                        edge: e.clone(),
                        at: Point(at.0.round(), at.1.round()),
                        meters: best,
                        extra: 0.,
                        ratio: if length == 0. { 0. } else { along / length },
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
    fn snap(&self, args: &Value) -> Result<Value> {
        let p = Point::parse(args)?;
        let leaves = self.candidates(p);
        self.prefetch_cells(leaves.iter().copied(), true)?;
        let mut hits = self.matches(p, &leaves)?;
        let hit = hits.remove(0);
        let e = &hit.edge;
        let points = self.geometry(hit.raw.leaf)?.oriented(e.geom)?;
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
        points: Vec<Point>,
        at: Point,
        meters: f64,
        ratio: f64,
        bearing: f64,
    ) -> Value {
        let [lat, lon] = at.array();
        let geometry: Vec<_> = points.into_iter().map(Point::array).collect();
        // Topics are assigned by the cell midpoint, not individual
        // positions, so both directions agree across quantization.
        let [south, north, west, east] = self.root.leaves[leaf].bounds;
        let x = (((east + west) / 2e7 + 180.) / 360. * 32768.)
            .floor()
            .clamp(0., 32767.) as u32;
        let y = ((1. - ((south + north) / 2e7).to_radians().tan().asinh() / std::f64::consts::PI)
            * 16384.)
            .floor()
            .clamp(0., 32767.) as u32;
        json!({"lat":lat,"lon":lon,"distMeters":meters,"leaf":leaf,"cellX":x,"cellY":y,
            "segment":segment_id(leaf,e.geom),"leafCell":leaf,"geomRef":e.geom,"ratio":ratio,"bearingDeg":bearing,
            "meters":f64::from(e.dm)/10.,"geometry":geometry,"roadClass":self.root.classes.get(e.class as usize),
            "freeflowKmh":if e.cost>0{f64::from(e.dm)*3.6/f64::from(e.cost)}else{0.}})
    }
}

#[cfg(test)]
mod tests;
