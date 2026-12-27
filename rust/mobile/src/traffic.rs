//! PulseMesh v1. All received traffic is validated against already-loaded
//! graph data. No packet can trigger downloads of a peer-selected road.
mod model;
mod sync;
mod trust;
mod wire;
use crate::{
    routing::{LiveState, MeshEdge, SegmentView},
    varint::{put, var},
};
use model::*;
use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use wire::*;

type Key = (u64, u64);
type Cell = (u64, u64);
const MAX_ROADS: usize = 1024;
const MAX_SEEN: usize = 32768;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64
}
fn zone(c: Cell) -> Cell {
    (c.0 >> 6, c.1 >> 6)
}

#[derive(Default)]
struct Rate {
    last: u64,
    tokens: u64,
    reports: VecDeque<u64>,
    forwards: VecDeque<u64>,
}
impl Rate {
    fn charge(&mut self, time: u64, count: u64, incident: bool, relay: bool) -> bool {
        self.tokens = (self.tokens + 2 * time.saturating_sub(self.last)).min(40);
        self.last = time;
        self.reports.retain(|t| *t + 600 > time);
        self.forwards.retain(|t| *t + 60 > time);
        if count > self.tokens
            || (incident && self.reports.len() >= 6)
            || (relay && self.forwards.len() >= 4)
        {
            return false;
        }
        self.tokens -= count;
        if incident {
            self.reports.push_back(time)
        }
        if relay {
            self.forwards.push_back(time)
        }
        true
    }
}
struct Pending {
    due: Instant,
    cell: Cell,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct TopicCache {
    epoch: Option<[u8; 8]>,
    windows: [u64; 3],
    window_len: usize,
    zones: BTreeSet<Cell>,
    list: Vec<String>,
    version: u64,
}

#[derive(Default)]
pub struct Traffic {
    sync: sync::SyncState,
    trust: trust::Ledger,
    epoch: Option<[u8; 8]>,
    contributing: bool,
    simulated: bool,
    demo: bool,
    route: Vec<Road>,
    roads: BTreeMap<Key, Road>,
    rows: BTreeMap<Key, VecDeque<Row>>,
    seen: FxHashMap<[u8; 16], u64>,
    seen_order: VecDeque<[u8; 16]>,
    rates: HashMap<String, Rate>,
    outgoing: Vec<Pending>,
    forwards: Vec<Vec<u8>>,
    position: Option<(Road, u64, u64)>,
    fixes: u64,
    speeds: VecDeque<f64>,
    last_fix: u64,
    moved: Option<(Key, u64)>,
    dwell: Option<u64>,
    suppress_until: u64,
    last_emit: u64,
    reported: [u64; 13],
    answered: BTreeMap<String, u64>,
    emitted: u64,
    suppressed: u64,
    last_reason: Option<&'static str>,
    accepted: u64,
    dropped: u64,
    simulated_at: u64,
    topic_cache: TopicCache,
}
impl Traffic {
    pub fn call(&mut self, a: &Value, epoch: &str, demo: bool) -> Result<Value, String> {
        let now = now();
        let prefix = hex::decode(epoch)
            .ok()
            .and_then(|v| v.get(..8)?.try_into().ok());
        if self.epoch != prefix || self.demo != demo {
            let route = if self.epoch.is_none() {
                std::mem::take(&mut self.route)
            } else {
                vec![]
            };
            *self = Self {
                epoch: prefix,
                demo,
                route,
                ..Self::default()
            };
            self.on_route();
        }
        self.expire(now);
        if a["action"] == "tick" {
            self.feedback(now);
        }
        let mut action = None;
        match a["action"].as_str().unwrap_or("status") {
            "start" => self.simulated = demo && a["simulated"] != false,
            "stop" => {
                *self = Self::default();
            }
            "simulate" => self.simulated = demo && a["enabled"] == true,
            "contribute" => {
                self.contributing = a["enabled"] == true;
                if !self.contributing {
                    self.forwards.clear();
                    self.speeds.clear();
                    self.moved = None;
                }
            }
            "location" => {
                self.fixes += 1;
                self.position = Road::from(&a["snap"])
                    .filter(|_| a["snap"]["distMeters"].as_f64().is_some_and(|d| d <= 50.))
                    .map(|r| {
                        (
                            r,
                            (a["snap"]["ratio"].as_f64().unwrap_or(0.).clamp(0., 1.) * 4095.)
                                .round() as u64,
                            now,
                        )
                    });
                let result = self.contribute(a, now);
                self.last_reason = result.err();
                if result.is_err() {
                    self.suppressed += 1;
                } else {
                    self.emitted += 1;
                }
            }
            "report" | "answer" => {
                action = Some(match self.report(a, now) {
                    Ok(()) => json!({"emitted":true}),
                    Err(reason) => json!({"emitted":false,"reason":reason}),
                })
            }
            "traffic" => {
                let limit = a["limit"].as_u64().unwrap_or(240).min(400) as usize;
                let segments: Vec<_> = self
                    .rows
                    .iter()
                    .filter_map(|(k, rows)| {
                        Some(display(self.roads.get(k)?, &aggregate(rows.iter(), now)?))
                    })
                    .take(limit)
                    .collect();
                return Ok(json!({"segments":segments}));
            }
            "incidents" => {
                let mut shown = BTreeSet::new();
                let mut list = vec![];
                for (key, road) in &self.roads {
                    for (kind, event) in self.events(*key, now) {
                        let direction = if both(kind) { key.1 & !1 } else { key.1 };
                        if shown.insert((key.0, direction, kind)) {
                            list.push(event.display(road, kind))
                        }
                    }
                }
                return Ok(json!({"incidents":list}));
            }
            "tick" | "status" => {}
            _ => return Err("unknown traffic action".into()),
        }
        if self.simulated {
            self.simulate(now)
        } else if self.simulated_at != 0 {
            for rows in self.rows.values_mut() {
                rows.retain(|r| !r.peer.starts_with("demo:"))
            }
            self.simulated_at = 0;
        }
        let mut status = self.status();
        if let Some(v) = action {
            status["lastAction"] = v;
        }
        Ok(status)
    }

    pub fn follow_edges(&mut self, edges: Vec<MeshEdge>) {
        self.route = edges
            .into_iter()
            .take(384)
            .map(Road::from_mesh_edge)
            .collect();
        self.on_route();
        if self.simulated {
            for rows in self.rows.values_mut() {
                rows.retain(|r| !r.peer.starts_with("demo:"))
            }
            self.simulated_at = 0;
            self.simulate(now())
        }
    }

    #[cfg(test)]
    pub fn follow(&mut self, route: &Value) {
        self.route = route["_meshEdges"]
            .as_array()
            .or_else(|| route["edges"].as_array())
            .into_iter()
            .flatten()
            .take(384)
            .filter_map(Road::from)
            .collect();
        self.on_route();
        if self.simulated {
            for rows in self.rows.values_mut() {
                rows.retain(|r| !r.peer.starts_with("demo:"))
            }
            self.simulated_at = 0;
            self.simulate(now())
        }
    }

    fn simulate(&mut self, now: u64) {
        if self.route.is_empty() || self.simulated_at + 5 > now {
            return;
        }
        let n = self.route.len();
        self.simulated_at = now;
        for i in 0..n.min(8) {
            let road = self.route[((now / 5) as usize + i) % n].clone();
            let speed = (road.free * (0.18 + 0.07 * i as f64) / 5.).clamp(0., 44.) as u8;
            for car in 0..3 {
                let sample = Sample::new(
                    road.key,
                    now,
                    Detail::Speed {
                        speed,
                        quality: 7,
                        meters: road.meters.round() as u64,
                    },
                );
                self.store(sample, road.clone(), format!("demo:{car}"), false);
            }
        }
    }

    fn events(&self, key: Key, now: u64) -> BTreeMap<usize, Incident> {
        let rows = self.rows.get(&key).into_iter().flatten();
        let sibling = self
            .rows
            .get(&(key.0, key.1 ^ 1))
            .into_iter()
            .flatten()
            .filter(|r| matches!(r.sample.detail, Detail::Incident { kind, .. } if both(kind)));
        incidents(rows.chain(sibling), now)
    }

    /// Typed `live_blend.js` observations passed directly to `Routing::route_with_live`
    /// without JSON round-trips.
    pub fn live_states(&self) -> FxHashMap<Key, LiveState> {
        let now_s = now();
        let now_ms_val = now_ms();
        let mut out = FxHashMap::default();
        for (key, rows) in &self.rows {
            let (Some(road), Some(agg)) = (self.roads.get(key), aggregate(rows.iter(), now_s))
            else {
                continue;
            };
            if agg.count < 3 {
                continue;
            }
            let speed_kmh = kmh(agg.speed);
            let penalty_ds = if road.meters > 0. && speed_kmh <= road.free * 0.65 {
                self.events(*key, now_s)
                    .iter()
                    .filter(|(_, i)| i.score >= 3000)
                    .map(|(k, _)| TYPES[k - 1].2)
                    .sum::<u64>()
                    .min(300)
                    .saturating_mul(10)
            } else {
                0
            };
            out.insert(
                *key,
                LiveState {
                    closed: false,
                    factor: None,
                    speed_mps: Some(speed_kmh / 3.6),
                    meters: (road.meters > 0.).then_some(road.meters),
                    confidence: agg.confidence.clamp(0.0, 1.0),
                    observed_at_ms: Some(now_ms_val - (agg.age as f64) * 1000.0),
                    penalty_ds,
                },
            );
        }
        out
    }

    #[cfg(test)]
    pub fn live(&self) -> Value {
        let now = now();
        let mut states = json!({});
        for (key, rows) in &self.rows {
            let (Some(road), Some(agg)) = (self.roads.get(key), aggregate(rows.iter(), now))
            else {
                continue;
            };
            if agg.count < 3 {
                continue;
            }
            let mut speed = kmh(agg.speed);
            if road.meters > 0. && speed <= road.free * 0.65 {
                let penalty = self
                    .events(*key, now)
                    .iter()
                    .filter(|(_, i)| i.score >= 3000)
                    .map(|(k, _)| TYPES[k - 1].2)
                    .sum::<u64>()
                    .min(300);
                speed = road.meters * 3.6 / (road.meters * 3.6 / speed + penalty as f64);
            }
            states[road.segment()] = json!(speed);
        }
        states
    }

    fn zones(&self) -> BTreeSet<Cell> {
        let mut zones = BTreeSet::new();
        if let Some((road, _, _)) = &self.position {
            zones.insert(zone(road.cell));
        }
        for road in &self.route {
            if zones.len() >= 24 {
                break;
            }
            zones.insert(zone(road.cell));
        }
        zones
    }

    /// Computes and caches the current topic list, only regenerating when
    /// epoch, time window set, or active zones actually change.
    pub fn topics_cached(&mut self) -> (u64, &[String]) {
        let Some(epoch) = self.epoch else {
            if !self.topic_cache.list.is_empty() || self.topic_cache.epoch.is_some() {
                self.topic_cache.epoch = None;
                self.topic_cache.list.clear();
                self.topic_cache.zones.clear();
                self.topic_cache.window_len = 0;
                self.topic_cache.version = self.topic_cache.version.wrapping_add(1);
            }
            return (self.topic_cache.version, &self.topic_cache.list);
        };
        let t = now();
        let (windows, window_len) = wire::topic_windows(t);
        let zones = self.zones();
        let unchanged = self.topic_cache.epoch == Some(epoch)
            && self.topic_cache.window_len == window_len
            && self.topic_cache.windows[..window_len] == windows[..window_len]
            && self.topic_cache.zones == zones;
        if !unchanged {
            self.topic_cache.list = wire::topics_for(&epoch, &zones, &windows[..window_len]);
            self.topic_cache.epoch = Some(epoch);
            self.topic_cache.windows = windows;
            self.topic_cache.window_len = window_len;
            self.topic_cache.zones = zones;
            self.topic_cache.version = self.topic_cache.version.wrapping_add(1);
        }
        (self.topic_cache.version, &self.topic_cache.list)
    }

    #[cfg(test)]
    pub fn topics(&self) -> Vec<String> {
        self.epoch
            .map_or_else(Vec::new, |e| wire::topics(&e, &self.zones(), now()))
    }

    pub fn status(&self) -> Value {
        let mut records = 0;
        let mut reports = 0;
        for row in self.rows.values().flatten() {
            match row.sample.detail {
                Detail::Speed { .. } => records += 1,
                Detail::Incident { .. } => reports += 1,
            }
        }
        let cells: BTreeSet<_> = self.route.iter().map(|r| r.cell).collect();
        let leaves: BTreeSet<_> = self.route.iter().map(|r| r.key.0).collect();
        json!({"types":types(),"contributing":self.contributing,"simulated":self.simulated,"records":records,"incidents":reports,
            "segments":self.rows.len(),"cells":cells.len(),"warmedLeaves":leaves.len(),"zones":self.zones().len(),
            "fixes":self.fixes,"emitted":self.emitted,"suppressed":self.suppressed,"lastReason":self.last_reason,
            "gossip":{"accepted":self.accepted,"dropped":self.dropped,"antiEntropyRounds":self.sync.rounds,"snapshotsMerged":self.sync.snapshots,"cellsRequested":self.sync.cells}})
    }

    fn expire(&mut self, now: u64) {
        self.rates.retain(|_, rate| rate.last + 600 >= now);
        self.seen.retain(|_, until| *until > now);
        if self.seen_order.len() > self.seen.len() * 2 + 128 {
            self.seen_order.retain(|id| self.seen.contains_key(id));
        }
        self.answered.retain(|_, until| *until > now);
        if self.position.as_ref().is_some_and(|p| p.2 + 30 < now) {
            self.position = None;
        }
        self.rows.retain(|k, rows| {
            rows.retain(|r| r.sample.until > now);
            if let Some(agg) = aggregate(rows.iter(), now).filter(|a| a.count >= 3) {
                if self
                    .roads
                    .get(k)
                    .is_some_and(|r| kmh(agg.speed) > 0.65 * r.free)
                {
                    let observed = now - agg.age;
                    for r in rows.iter_mut() {
                        if let Detail::Incident { kind, .. } = r.sample.detail {
                            if r.contradicted != observed && TYPES[kind - 1].2 > 0 {
                                r.contradicted = observed;
                                r.sample.until = now + (r.sample.until - now) / 4;
                            }
                        }
                    }
                }
            }
            !rows.is_empty()
        });
        self.roads.retain(|k, _| self.rows.contains_key(k));
    }

    fn evict_lowest_road(&mut self) {
        let victim = self
            .rows
            .iter()
            .map(|(&k, rows)| {
                let weight = rows
                    .iter()
                    .map(|r| r.sample.until.saturating_add(u64::from(r.trust.max(0) as u32 / 100)))
                    .max()
                    .unwrap_or(0);
                let count = rows.len();
                ((weight, count), k)
            })
            .min_by_key(|&(score, _)| score)
            .map(|(_, k)| k);
        if let Some(k) = victim {
            self.rows.remove(&k);
            self.roads.remove(&k);
        }
    }

    fn store(&mut self, sample: Sample, road: Road, peer: String, forwarded: bool) {
        if self.roads.len() >= MAX_ROADS && !self.roads.contains_key(&sample.key) {
            self.evict_lowest_road();
        }
        while self.seen.len() >= MAX_SEEN && !self.seen.contains_key(&sample.id) {
            let Some(old) = self.seen_order.pop_front() else {
                break;
            };
            self.seen.remove(&old);
        }
        if self.seen.insert(sample.id, sample.until).is_none() {
            self.seen_order.push_back(sample.id);
        }
        self.roads.entry(sample.key).or_insert(road);
        let rows = self.rows.entry(sample.key).or_default();
        if rows.len() >= 64 {
            rows.pop_front();
        }
        rows.push_back(Row {
            trust: self.trust.get(&peer),
            reviewed: false,
            peer,
            sample,
            forwarded,
            contradicted: 0,
        });
    }
}

impl Traffic {
    /// Reticent mode never publishes our own speed on a public topic.
    /// Only an explicitly requested incident can go straight to gossip.
    fn contribute(&mut self, a: &Value, now: u64) -> Result<(), &'static str> {
        if !self.contributing {
            return Err("contribution disabled");
        }
        if a["contributeTraffic"] == false {
            self.speeds.clear();
            self.moved = None;
            return Err("reticent:place:stop");
        }
        if a["batteryLevel"].as_f64().is_some_and(|b| b < 0.2) && a["charging"] != true {
            return Err("battery");
        }
        let (road, _, _) = self.position.as_ref().ok_or("off-road")?;
        if matches!(road.class.as_str(), "residential" | "unclassified") {
            return Err("reticent:place:class");
        }
        let dist = a["snap"]["distMeters"].as_f64().ok_or("off-road")?;
        let mut quality = 7 - [5., 10., 15., 20., 30., 40.]
            .iter()
            .filter(|d| dist > **d)
            .count() as u8;
        if let (Some(course), Some(bearing)) =
            (a["courseDeg"].as_f64(), a["snap"]["bearingDeg"].as_f64())
        {
            let delta = ((course - bearing + 180.).rem_euclid(360.) - 180.).abs();
            if delta > 60. {
                return Err("quality");
            }
            if delta > 30. {
                quality = quality.saturating_sub(2).max(1)
            }
        }
        let speed = a["speedMps"]
            .as_f64()
            .filter(|v| *v >= 0. && *v < 62.5)
            .ok_or("speed-range")?;
        if self.last_fix + 10 < now {
            self.speeds.clear();
            self.dwell = None
        }
        self.last_fix = now;
        self.speeds.push_back(speed);
        if self.speeds.len() > 3 {
            self.speeds.pop_front();
        }
        let speed = (self.speeds.iter().sum::<f64>() * 3.6 / self.speeds.len() as f64 / 5.) as u8;
        if speed == 0 {
            let start = self.dwell.get_or_insert(now);
            if now >= *start + 90 {
                self.suppress_until = self.suppress_until.max(now + 90)
            }
            if !self.moved.is_some_and(|((leaf, geom), t)| {
                t + 60 >= now && road.key.0 == leaf && (road.key.1 >> 1).abs_diff(geom >> 1) <= 1
            }) {
                return Err("stationary-off-road");
            }
        } else {
            self.dwell = None;
            self.moved = Some((road.key, now));
        }
        if now < self.suppress_until || now < self.last_emit + 15 {
            return Err("reticent:gap");
        }
        let unexpected = self
            .rows
            .get(&road.key)
            .and_then(|rows| aggregate(rows.iter(), now))
            .is_some_and(|agg| agg.confidence >= 0.4 && agg.speed.abs_diff(speed) >= 3);
        if !unexpected {
            if self.last_emit + 120 > now {
                return Err("reticent:company:gap");
            }
            let has_peer = self.rows.get(&road.key).is_some_and(|rows| {
                rows.iter().any(|r| {
                    r.peer != "self"
                        && r.sample.time + 60 >= now
                        && matches!(r.sample.detail, Detail::Speed { .. })
                })
            });
            if !has_peer {
                return Err("reticent:company:alone");
            }
            if rand::random::<f64>() >= 0.05 {
                return Err("reticent:company:sample");
            }
        }
        if !self.demo && (a["forwarderAvailable"] != true || self.forwards.len() >= 4) {
            return Err("reticent:forward:no-pool");
        }
        let epoch = self.epoch.ok_or("no-epoch")?;
        let sample = Sample::new(
            road.key,
            now,
            Detail::Speed {
                speed,
                quality,
                meters: road.meters.round().clamp(0., 100000.) as u64,
            },
        );
        if !road.accepts(&sample) {
            return Err("reticent:place:class");
        }
        if !self.demo {
            self.forwards
                .push(wire::forward(&epoch, sample.encode(&epoch)))
        }
        self.last_emit = now;
        self.store(sample, road.clone(), "self".into(), true);
        Ok(())
    }

    fn report(&mut self, a: &Value, now: u64) -> Result<(), &'static str> {
        if a["acknowledgedPublic"] != true {
            return Err("disclosure-not-acknowledged");
        }
        let epoch = self.epoch.ok_or("no-epoch")?;
        let (road, ratio, _) = self
            .position
            .as_ref()
            .filter(|v| v.2 + 30 >= now)
            .ok_or("no-position")?;
        let answer = a["action"] == "answer";
        let (kind, polarity, id) = if answer {
            let key = a["key"].as_str().ok_or("no-incident")?;
            if self.answered.contains_key(key) {
                return Err("already-answered");
            }
            let (target, kind) = key.split_once('|').ok_or("no-incident")?;
            let kind = kind.parse::<usize>().map_err(|_| "unknown-type")?;
            if target != format!("{}/{}", road.key.0, road.key.1)
                || !self.events(road.key, now).contains_key(&kind)
            {
                return Err("no-incident");
            }
            let polarity = match a["polarity"].as_u64() {
                Some(v @ (2 | 3)) => v as u8,
                _ => return Err("bad-polarity"),
            };
            (kind, polarity, key)
        } else {
            let kind = a["type"]
                .as_u64()
                .filter(|k| (1..=13).contains(k))
                .ok_or("unknown-type")? as usize;
            if self.reported[kind - 1] + 300 > now {
                return Err("rate");
            }
            (kind, 1, "")
        };
        if self.outgoing.len() >= 128 {
            return Err("rate");
        }
        let sample = Sample::new(
            road.key,
            now,
            Detail::Incident {
                kind,
                polarity,
                ratio: *ratio,
            },
        );
        if !road.accepts(&sample) {
            return Err("suppressed-by-policy");
        }
        if answer {
            self.answered.insert(id.into(), sample.until);
        } else {
            self.reported[kind - 1] = now;
        }
        self.suppress_until = now + 120;
        if !self.demo {
            self.outgoing.push(Pending {
                due: Instant::now(),
                cell: road.cell,
                bytes: sample.encode(&epoch),
            })
        }
        self.store(sample, road.clone(), "self".into(), false);
        Ok(())
    }

    pub fn drain(&mut self) -> Vec<(String, Vec<u8>)> {
        let Some(epoch) = self.epoch else {
            return vec![];
        };
        let mut out = vec![];
        let current = Instant::now();
        let window = now() / 300;
        for item in std::mem::take(&mut self.outgoing) {
            if current < item.due {
                self.outgoing.push(item);
            } else if current.duration_since(item.due).as_secs() <= 30 {
                out.push((topic(&epoch, item.cell, window), item.bytes))
            }
        }
        out
    }

    pub fn forwards(&mut self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.forwards)
    }

    fn cached_road(&self, key: Key, view: &SegmentView) -> Option<Road> {
        self.roads
            .get(&key)
            .or_else(|| self.route.iter().find(|road| road.key == key))
            .cloned()
            .or_else(|| view.segment(key.0, key.1).map(Road::from_mesh_edge))
    }

    pub fn receive(&mut self, topic: &str, peer: &str, data: &[u8], view: &SegmentView) {
        if self.ingest(Some(topic), peer, data, view).is_none() {
            self.dropped += 1;
        }
    }

    pub fn forward(&mut self, peer: &str, data: &[u8], view: &SegmentView) {
        if self.ingest(None, peer, data, view).is_none() {
            self.dropped += 1;
        }
    }

    fn ingest(
        &mut self,
        address: Option<&str>,
        peer: &str,
        data: &[u8],
        view: &SegmentView,
    ) -> Option<()> {
        if self.demo
            || peer.is_empty()
            || peer.len() > 128
            || peer == "self"
            || peer.starts_with("demo:")
        {
            return None;
        }
        let epoch = self.epoch?;
        let now = now();
        let relay = address.is_none();
        let (delay, data) = if relay {
            unwrap_forward(data, &epoch)?
        } else {
            (0, data)
        };
        let samples = wire::read(data, &epoch, now)?;
        let incident = data.starts_with(b"PMI1");
        // Avoid allocating `peer.to_owned()` on rate-table hits.
        let allowed = if let Some(rate) = self.rates.get_mut(peer) {
            rate.charge(now, samples.len() as u64, incident, relay)
        } else {
            if self.rates.len() >= 256 {
                return None;
            }
            let mut rate = Rate::default();
            let ok = rate.charge(now, samples.len() as u64, incident, relay);
            self.rates.insert(peer.to_owned(), rate);
            ok
        };
        if !allowed {
            return None;
        }
        let mut entries = Vec::new();
        let mut ids = BTreeSet::new();
        let mut target = None;
        for sample in samples {
            if self.seen.contains_key(&sample.id) || !ids.insert(sample.id) {
                return None;
            }
            let road = self.cached_road(sample.key, view)?;
            if !road.accepts(&sample) {
                self.penalize(peer, now);
                return None;
            }
            if let Some(expected) = address {
                if !((now / 300).saturating_sub(1)..=now / 300 + 1)
                    .any(|w| topic(&epoch, road.cell, w) == expected)
                {
                    return None;
                }
            }
            if target.replace(road.cell).is_some_and(|c| c != road.cell) {
                return None;
            }
            entries.push((sample, road));
        }
        if relay {
            if self.outgoing.len() >= 128 {
                return None;
            }
            self.outgoing.push(Pending {
                due: Instant::now() + Duration::from_millis(delay),
                cell: target?,
                bytes: data.to_vec(),
            })
        }
        self.accepted += entries.len() as u64;
        for (sample, road) in entries {
            self.store(sample, road, peer.to_owned(), relay)
        }
        Some(())
    }
}

#[cfg(test)]
mod tests;
