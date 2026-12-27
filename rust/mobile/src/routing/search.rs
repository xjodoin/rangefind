//! Hierarchical bidirectional edge search with async HTTP/2 overlay wave
//! prefetching, `FxHashMap`, LRU shortcut expansion cache, and `live_blend.js`
//! traffic costing semantics.
use super::*;
use crate::io::{CancelToken, CANCELLED_ERR};
use rustc_hash::{FxHashMap, FxHashSet};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) struct Rules<'a> {
    root: &'a Root,
    pub bucket: usize,
    mask: u32,
    live: FxHashMap<(usize, u32), LiveState>,
    dirty: Vec<FxHashSet<usize>>,
    vehicle: [u32; 4],
    shut: FxHashSet<u32>,
    pub now: (u32, u32, u32),
    now_ms: f64,
}

fn clock(value: &Value) -> Result<(u32, u32, u32)> {
    let stamp: libc::time_t = if value.is_null() {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_secs() as _
    } else {
        let ms = value
            .as_f64()
            .or_else(|| {
                value
                    .as_str()
                    .and_then(rangefind::engine::filters::parse_date)
            })
            .ok_or("Invalid route departure time")?;
        (ms / 1000.).floor() as _
    };
    let wall_time = value.as_str().is_some_and(|s| {
        let s = s.trim();
        matches!(s.as_bytes().get(10), Some(b'T' | b't' | b' '))
            && s[11..].contains(':')
            && !s[11..].contains(['+', '-', 'Z', 'z'])
    });
    // SAFETY: libc receives an immutable time_t and a distinct writable tm.
    let t = unsafe {
        let mut t = std::mem::MaybeUninit::<libc::tm>::uninit();
        let ptr = if wall_time {
            libc::gmtime_r(&stamp, t.as_mut_ptr())
        } else {
            libc::localtime_r(&stamp, t.as_mut_ptr())
        };
        if ptr.is_null() {
            return Err("Unsupported date".into());
        }
        t.assume_init()
    };
    Ok((
        t.tm_mon as u32 + 1,
        t.tm_wday as u32,
        (t.tm_hour * 60 + t.tm_min) as u32,
    ))
}

impl<'a> Rules<'a> {
    fn new(root: &'a Root, args: &Value) -> Result<Self> {
        let (_, day, minute) = clock(&args["departureTime"])?;
        let bucket = if let Some(name) = args["bucket"].as_str() {
            root.buckets
                .iter()
                .position(|b| b.name == name)
                .ok_or("Invalid route bucket")?
        } else if args["departureTime"].is_null() {
            0
        } else {
            let hour = (minute / 60) as u8;
            root.buckets
                .iter()
                .rposition(|b| {
                    b.rules.iter().any(|[days, start, end]| {
                        days & (1 << day) != 0 && *start <= hour && hour < *end
                    })
                })
                .unwrap_or(0)
        };
        let mut shut = FxHashSet::default();
        let windows = &root.buckets[bucket].rules;
        for (i, rule) in root.bans.iter().enumerate() {
            if !windows.is_empty()
                && windows.iter().all(|[days, s, e]| {
                    u32::from(*days) & rule[0] == u32::from(*days)
                        && u32::from(*s) * 60 >= rule[1]
                        && u32::from(*e) * 60 <= rule[2]
                })
            {
                shut.insert(i as u32 + 1);
            }
        }
        let v = &args["vehicle"];
        let size = |key: &str, scale: f64| -> Result<u32> {
            if v[key].is_null() {
                return Ok(0);
            }
            let n = v[key]
                .as_f64()
                .or_else(|| v[key].as_str()?.parse().ok())
                .filter(|n| n.is_finite() && *n >= 0.)
                .ok_or("Invalid vehicle dimensions")?;
            Ok((n * scale).round() as u32)
        };
        let vehicle = [
            size("heightM", 100.)?,
            size("weightT", 1000.)?,
            size("widthM", 100.)?,
            size("lengthM", 100.)?,
        ];
        let psv = v["psv"] == true;
        let hgv = v["hgv"] == true || (!psv && v["taxi"] != true && vehicle[1] >= 3500);
        let occupancy = v["occupancy"].as_u64().unwrap_or(1);
        let mut mask = 0;
        for (avoid, bit) in [
            (args["avoid"]["tolls"] == true, 2),
            (args["avoid"]["ferries"] == true, 4),
            (v["hazmat"] == true, 8),
            (hgv, 16),
            (!psv, 32),
            (!psv && occupancy < 2, 64),
            (!psv && occupancy < 3, 128),
        ] {
            if avoid {
                mask |= bit
            }
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as f64;
        Ok(Self {
            root,
            bucket,
            mask,
            vehicle,
            shut,
            live: FxHashMap::default(),
            dirty: vec![FxHashSet::default(); root.spans.len()],
            now: clock(&args["departAt"])?,
            now_ms,
        })
    }

    fn apply_parsed_traffic(
        &mut self,
        cache: &Cache,
        parsed: Vec<(usize, u32, LiveState)>,
        leaves: &mut Vec<usize>,
    ) {
        for (leaf, geom, state) in parsed {
            let Some((cell, _, _)) = cache.cells.get(&leaf) else {
                continue;
            };
            if !cell.edges.iter().any(|e| e.geom == geom) {
                continue;
            }
            self.live.insert((leaf, geom), state);
            for (dirty, span) in self.dirty.iter_mut().zip(&self.root.spans) {
                dirty.insert(leaf / span);
            }
            leaves.push(leaf);
        }
    }

    pub fn has_live(&self, leaf: usize, e: &Edge) -> bool {
        self.live.contains_key(&(leaf, e.geom))
    }

    /// Unified `live_blend.js` cost calculation:
    /// - Closed road -> `None` (infinite cost / impassable).
    /// - Confidence weighting with `exp(-ageSeconds / 60)` decay.
    /// - Allows faster-than-freeflow (`factor < 1`).
    /// - Clamps blended factor to `[0.25, 10.0]` and adds `penalty_ds`.
    pub fn traffic_cost(&self, leaf: usize, e: &Edge) -> Option<u64> {
        let base = self.cost(e);
        let Some(state) = self.live.get(&(leaf, e.geom)) else {
            return Some(base);
        };
        if state.closed {
            return None;
        }
        let static_seconds = base as f64 / 10.0;
        let factor = state.factor.or_else(|| {
            let speed_mps = state.speed_mps?;
            if static_seconds <= 0.0 {
                return None;
            }
            let meters = state.meters.unwrap_or_else(|| f64::from(e.dm) / 10.0);
            if !meters.is_finite() || meters <= 0.0 {
                return None;
            }
            Some((meters / speed_mps.max(1.4)) / static_seconds)
        });
        let Some(factor) = factor.filter(|f| f.is_finite() && *f > 0.0) else {
            return Some(base);
        };
        let mut confidence = state.confidence.clamp(0.0, 1.0);
        if let Some(observed_at) = state.observed_at_ms.filter(|t| t.is_finite()) {
            let age_s = ((self.now_ms - observed_at) / 1000.0).max(0.0);
            confidence *= (-age_s / 60.0).exp();
        }
        let blended = (confidence * factor + (1.0 - confidence)).clamp(0.25, 10.0);
        let weighted = (base as f64 * blended).round().max(1.0) as u64;
        Some(weighted.saturating_add(state.penalty_ds))
    }

    fn admits(&self, flags: u32, limit: u32) -> bool {
        if flags & self.mask != 0 {
            return false;
        }
        limit == 0
            || self
                .root
                .limits
                .get(limit as usize - 1)
                .is_some_and(|limits| {
                    limits
                        .iter()
                        .zip(self.vehicle)
                        .all(|(&max, v)| max == 0 || v <= max)
                })
    }

    fn allowed(&self, e: &Edge) -> bool {
        self.admits(e.flags, e.limit) && !self.shut.contains(&e.ban)
    }

    pub fn cost(&self, e: &Edge) -> u64 {
        let factor = self.root.buckets[self.bucket]
            .factors
            .get(e.class as usize)
            .copied()
            .unwrap_or(1000);
        if factor == 1000 {
            return u64::from(e.cost);
        }
        ((u64::from(e.cost) * u64::from(factor) + 500) / 1000).max(1)
    }

    fn restrict(&self, hits: Vec<Snap>, extra: f64) -> Result<Vec<Snap>> {
        let n = hits.iter().take(8).take_while(|s| s.extra <= extra).count();
        let mut allowed = hits
            .into_iter()
            .enumerate()
            .filter(|(_, s)| self.allowed(&s.edge))
            .peekable();
        let first = allowed
            .peek()
            .ok_or("No nearby road permits this vehicle and avoidance profile")?
            .0;
        Ok(allowed
            .take_while(|(i, _)| first >= n || *i < n)
            .take(n)
            .map(|(_, s)| s)
            .collect())
    }
}

fn parse_live_entries(
    root: &Root,
    json_data: &Value,
    typed: Option<&FxHashMap<(u64, u64), LiveState>>,
) -> Vec<(usize, u32, LiveState)> {
    let mut out = Vec::new();
    if let Some(map) = typed {
        out.reserve(map.len());
        for (&(leaf, geom), &state) in map {
            let Ok(leaf_u) = usize::try_from(leaf) else {
                continue;
            };
            let Ok(geom_u) = u32::try_from(geom) else {
                continue;
            };
            if leaf_u < root.leaves.len() {
                out.push((leaf_u, geom_u, state));
            }
        }
    }
    if let Some(states) = json_data.as_object() {
        out.reserve(states.len());
        for (segment, raw) in states {
            let Some(state) = LiveState::from_json(raw) else {
                continue;
            };
            let mut parts = segment.split('/').map(|s| s.parse::<u32>().ok());
            let (Some(Some(leaf)), Some(Some(line)), Some(Some(dir @ 0..=1)), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            let Some(geom) = line.checked_mul(2).and_then(|n| n.checked_add(dir)) else {
                continue;
            };
            let leaf_u = leaf as usize;
            if leaf_u < root.leaves.len() {
                out.push((leaf_u, geom, state));
            }
        }
    }
    out
}

#[derive(Clone, Copy)]
enum Kind {
    Raw(Raw),
    Crossing,
    Shortcut(usize),
}

#[derive(Clone, Copy)]
struct Link {
    from: u32,
    to: u32,
    cost: u64,
    kind: Kind,
}

#[derive(Clone, Hash, Eq, PartialEq)]
struct ExpansionKey {
    level: usize,
    from: u32,
    to: u32,
    cost: u64,
    bucket: usize,
    mask: u32,
    vehicle: [u32; 4],
}

/// True LRU shortcut expansion cache (replaces cliff-wipe `clear()`).
#[derive(Default)]
pub(super) struct Expansions {
    paths: FxHashMap<ExpansionKey, (Box<[Link]>, u64)>,
    order: BTreeMap<u64, ExpansionKey>,
    tick: u64,
    links: usize,
}

impl Expansions {
    fn get(&mut self, key: &ExpansionKey) -> Option<Box<[Link]>> {
        let old = self.paths.get(key)?.1;
        self.tick = self.tick.wrapping_add(1);
        let t = self.tick;
        self.order.remove(&old);
        self.order.insert(t, key.clone());
        let entry = self.paths.get_mut(key)?;
        entry.1 = t;
        Some(entry.0.clone())
    }

    fn insert(&mut self, key: ExpansionKey, links: Vec<Link>) {
        if links.is_empty() || links.len() > 4096 {
            return;
        }
        if let Some((prev, prev_tick)) = self.paths.remove(&key) {
            self.order.remove(&prev_tick);
            self.links = self.links.saturating_sub(prev.len());
        }
        while self.paths.len() >= 1024 || self.links + links.len() > 16384 {
            let Some((&oldest_tick, oldest_key)) = self.order.iter().next() else {
                break;
            };
            let k = oldest_key.clone();
            self.order.remove(&oldest_tick);
            if let Some((evicted, _)) = self.paths.remove(&k) {
                self.links = self.links.saturating_sub(evicted.len());
            }
        }
        self.tick = self.tick.wrapping_add(1);
        let t = self.tick;
        self.links += links.len();
        self.order.insert(t, key.clone());
        self.paths.insert(key, (links.into_boxed_slice(), t));
    }
}

#[derive(Default)]
struct Frontier {
    queue: BinaryHeap<Reverse<(u64, u32)>>,
    // Each node retains its best cost, endpoint index (start or end), and link.
    visited: FxHashMap<u32, (u64, usize, Option<Link>)>,
}

impl Frontier {
    #[inline]
    fn relax(&mut self, node: u32, cost: u64, endpoint: usize, link: Option<Link>) -> bool {
        if self.visited.get(&node).is_none_or(|prev| cost < prev.0) {
            self.visited.insert(node, (cost, endpoint, link));
            self.queue.push(Reverse((cost, node)));
            true
        } else {
            false
        }
    }
}

type Pair = (u32, u32);
type Seed = (u32, u64);

struct Path {
    unpenalized_cost: u64,
    start: usize,
    end: usize,
    links: Vec<Link>,
    same: bool,
}

enum Area<'a> {
    Query(&'a [FxHashSet<usize>]),
    Child(usize, usize),
}

impl Graph {
    /// Prefetch all raw cells and hierarchy overlays needed by a query area in
    /// one multiplexed HTTP/2 wave before running Dijkstra.
    fn prefetch_area(&self, rules: &Rules, area: &Area, cancel: Option<&CancelToken>) -> Result<()> {
        if !self.remote {
            return Ok(());
        }
        let Area::Query(sets) = area else {
            return Ok(());
        };
        let top = self.root.spans.len();
        let mut pending = Vec::new();
        {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            for &leaf in &sets[0] {
                if !cache.cells.contains_key(&leaf) {
                    if let Some(l) = self.root.leaves.get(leaf) {
                        pending.push(l.cell);
                    }
                }
            }
            for level in 1..top {
                for &id in &sets[level] {
                    if !cache.overlays.contains_key(&(level, id, rules.bucket)) {
                        if let Some(p) = self
                            .root
                            .overlays
                            .get(level - 1)
                            .and_then(|v| v.get(id))
                            .and_then(|v| v.get(rules.bucket))
                        {
                            pending.push(*p);
                        }
                    }
                }
            }
            if !self.root.sliced && !cache.overlays.contains_key(&(top, 0, rules.bucket)) {
                if let Some(p) = self
                    .root
                    .overlays
                    .get(top - 1)
                    .and_then(|v| v.first())
                    .and_then(|v| v.get(rules.bucket))
                {
                    pending.push(*p);
                }
            }
        }
        self.prefetch(pending, cancel)
    }

    fn shortest(
        &self,
        rules: &Rules,
        area: Area,
        starts: &[Seed],
        ends: &[Seed],
        penalties: &FxHashSet<Pair>,
        bound: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Path>> {
        self.prefetch_area(rules, &area, cancel)?;
        let can_bidirectional = matches!(area, Area::Child(..)) || !self.root.sliced;
        if can_bidirectional {
            self.shortest_bidirectional(rules, area, starts, ends, penalties, bound, cancel)
        } else {
            self.shortest_forward(rules, area, starts, ends, penalties, bound, cancel)
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn shortest_bidirectional(
        &self,
        rules: &Rules,
        area: Area,
        starts: &[Seed],
        ends: &[Seed],
        penalties: &FxHashSet<Pair>,
        bound: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Path>> {
        let mut fwd = Frontier::default();
        let mut bwd = Frontier::default();
        let mut best = bound;
        let mut meeting: Option<(u32, usize, usize)> = None;

        for (i, &(node, cost)) in starts.iter().enumerate() {
            if cost < best {
                fwd.relax(node, cost, i, None);
            }
        }
        for (i, &(node, cost)) in ends.iter().enumerate() {
            if cost < best {
                bwd.relax(node, cost, i, None);
                if let Some(&(fc, start_i, _)) = fwd.visited.get(&node) {
                    let total = fc.saturating_add(cost);
                    if total < best {
                        best = total;
                        meeting = Some((node, start_i, i));
                    }
                }
            }
        }

        // Precompute incoming edges for active raw cells once (exact coverage).
        let top = self.root.spans.len();
        let mut raw_rev: FxHashMap<u32, Vec<(u32, Raw, u64)>> = FxHashMap::default();
        match area {
            Area::Child(0, id) => {
                let cell = self.cell(id)?;
                for (edge_idx, e) in cell.edges.iter().enumerate() {
                    if self.root.leaf(e.to) != id || !rules.allowed(e) {
                        continue;
                    }
                    let Some(w) = rules.traffic_cost(id, e) else {
                        continue;
                    };
                    raw_rev
                        .entry(e.to)
                        .or_default()
                        .push((e.from, Raw { leaf: id, edge: edge_idx }, w));
                }
            }
            Area::Query(sets) => {
                for &leaf in &sets[0] {
                    let cell = self.cell(leaf)?;
                    for (edge_idx, e) in cell.edges.iter().enumerate() {
                        if !rules.allowed(e) {
                            continue;
                        }
                        let Some(w) = rules.traffic_cost(leaf, e) else {
                            continue;
                        };
                        raw_rev.entry(e.to).or_default().push((
                            e.from,
                            Raw {
                                leaf,
                                edge: edge_idx,
                            },
                            w,
                        ));
                    }
                }
            }
            _ => {}
        }

        // Active overlay list for backward search (when `!self.root.sliced`).
        let mut bwd_overlays: Vec<(usize, Arc<Overlay>)> = Vec::new();
        match area {
            Area::Child(level, id) if level > 0 => {
                bwd_overlays.push((level, self.overlay(level, id, rules.bucket)?));
            }
            Area::Query(sets) => {
                for level in 1..top {
                    for &id in &sets[level] {
                        let rep_leaf = id * self.root.spans[level];
                        bwd_overlays.push((level, self.overlay(level, rep_leaf, rules.bucket)?));
                    }
                }
                if top > 0 {
                    bwd_overlays.push((top, self.overlay(top, 0, rules.bucket)?));
                }
            }
            _ => {}
        }

        let mut pops = 0u32;
        loop {
            if pops & 255 == 0 && cancel.is_some_and(CancelToken::is_cancelled) {
                return Err(CANCELLED_ERR.into());
            }
            pops = pops.wrapping_add(1);
            let (Some(&Reverse((fc, _))), Some(&Reverse((bc, _)))) =
                (fwd.queue.peek(), bwd.queue.peek())
            else {
                break;
            };
            if fc.saturating_add(bc) >= best {
                break;
            }
            if fc <= bc {
                let Some(Reverse((cost, node))) = fwd.queue.pop() else {
                    break;
                };
                let (known, origin, _) = fwd.visited[&node];
                if cost != known || cost >= best {
                    continue;
                }
                let leaf = self.root.leaf(node);
                let levels = match area {
                    Area::Child(level, _) => level..=level,
                    Area::Query(_) => 0..=top,
                };
                for level in levels {
                    if let Area::Query(sets) = area {
                        if level < top && !sets[level].contains(&(leaf / self.root.spans[level])) {
                            continue;
                        }
                    }
                    if level == 0 {
                        let cell = self.cell(leaf)?;
                        for edge in cell.row(node) {
                            let e = &cell.edges[edge];
                            if matches!(area, Area::Child(_, id) if self.root.leaf(e.to) != id)
                                || !rules.allowed(e)
                            {
                                continue;
                            }
                            let Some(w) = rules.traffic_cost(leaf, e) else {
                                continue;
                            };
                            let paid = if penalties.contains(&(node, e.to)) {
                                (w * 13 + 5) / 10
                            } else {
                                w
                            };
                            let nc = cost.saturating_add(paid);
                            if nc < best {
                                let link = Link {
                                    from: node,
                                    to: e.to,
                                    cost: w,
                                    kind: Kind::Raw(Raw { leaf, edge }),
                                };
                                if fwd.relax(e.to, nc, origin, Some(link)) {
                                    if let Some(&(other_c, end_i, _)) = bwd.visited.get(&e.to) {
                                        let total = nc.saturating_add(other_c);
                                        if total < best {
                                            best = total;
                                            meeting = Some((e.to, origin, end_i));
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        let graph = self.overlay(level, leaf, rules.bucket)?;
                        for e in graph.row(node) {
                            if e.clique
                                && rules.dirty[level - 1]
                                    .contains(&(leaf / self.root.spans[level - 1]))
                                || !e.clique && rules.dirty[0].contains(&leaf)
                            {
                                continue;
                            }
                            if !rules.admits(e.flags, e.limit) {
                                continue;
                            }
                            let w = u64::from(e.cost);
                            let paid = if penalties.contains(&(node, e.to)) {
                                (w * 13 + 5) / 10
                            } else {
                                w
                            };
                            let nc = cost.saturating_add(paid);
                            if nc < best {
                                let kind = if e.clique {
                                    Kind::Shortcut(level)
                                } else {
                                    Kind::Crossing
                                };
                                let link = Link {
                                    from: node,
                                    to: e.to,
                                    cost: w,
                                    kind,
                                };
                                if fwd.relax(e.to, nc, origin, Some(link)) {
                                    if let Some(&(other_c, end_i, _)) = bwd.visited.get(&e.to) {
                                        let total = nc.saturating_add(other_c);
                                        if total < best {
                                            best = total;
                                            meeting = Some((e.to, origin, end_i));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } else {
                let Some(Reverse((cost, node))) = bwd.queue.pop() else {
                    break;
                };
                let (known, end_i, _) = bwd.visited[&node];
                if cost != known || cost >= best {
                    continue;
                }
                if let Some(incoming) = raw_rev.get(&node) {
                    for &(from, raw, w) in incoming {
                        let paid = if penalties.contains(&(from, node)) {
                            (w * 13 + 5) / 10
                        } else {
                            w
                        };
                        let nc = cost.saturating_add(paid);
                        if nc < best {
                            let link = Link {
                                from,
                                to: node,
                                cost: w,
                                kind: Kind::Raw(raw),
                            };
                            if bwd.relax(from, nc, end_i, Some(link)) {
                                if let Some(&(other_c, start_i, _)) = fwd.visited.get(&from) {
                                    let total = other_c.saturating_add(nc);
                                    if total < best {
                                        best = total;
                                        meeting = Some((from, start_i, end_i));
                                    }
                                }
                            }
                        }
                    }
                }
                for &(level, ref graph) in &bwd_overlays {
                    for e in graph.rev_row(node) {
                        let from_leaf = self.root.leaf(e.from);
                        if let Area::Query(sets) = area {
                            if level < top
                                && !sets[level].contains(&(from_leaf / self.root.spans[level]))
                            {
                                continue;
                            }
                        }
                        if e.clique
                            && rules.dirty[level - 1]
                                .contains(&(from_leaf / self.root.spans[level - 1]))
                            || !e.clique && rules.dirty[0].contains(&from_leaf)
                        {
                            continue;
                        }
                        if !rules.admits(e.flags, e.limit) {
                            continue;
                        }
                        let w = u64::from(e.cost);
                        let paid = if penalties.contains(&(e.from, node)) {
                            (w * 13 + 5) / 10
                        } else {
                            w
                        };
                        let nc = cost.saturating_add(paid);
                        if nc < best {
                            let kind = if e.clique {
                                Kind::Shortcut(level)
                            } else {
                                Kind::Crossing
                            };
                            let link = Link {
                                from: e.from,
                                to: node,
                                cost: w,
                                kind,
                            };
                            if bwd.relax(e.from, nc, end_i, Some(link)) {
                                if let Some(&(other_c, start_i, _)) = fwd.visited.get(&e.from) {
                                    let total = other_c.saturating_add(nc);
                                    if total < best {
                                        best = total;
                                        meeting = Some((e.from, start_i, end_i));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let Some((meet, start, end)) = meeting else {
            return Ok(None);
        };
        let mut links = Vec::new();
        let mut cur = meet;
        while let Some(link) = fwd.visited[&cur].2 {
            links.push(link);
            cur = link.from;
        }
        links.reverse();
        cur = meet;
        while let Some(link) = bwd.visited[&cur].2 {
            links.push(link);
            cur = link.to;
        }
        let unpenalized_cost = starts[start]
            .1
            .saturating_add(ends[end].1)
            .saturating_add(links.iter().fold(0u64, |acc, l| acc.saturating_add(l.cost)));
        Ok(Some(Path {
            unpenalized_cost,
            start,
            end,
            links,
            same: false,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn shortest_forward(
        &self,
        rules: &Rules,
        area: Area,
        starts: &[Seed],
        ends: &[Seed],
        penalties: &FxHashSet<Pair>,
        bound: u64,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<Path>> {
        let mut s = Frontier::default();
        for (i, &(node, cost)) in starts.iter().enumerate() {
            s.relax(node, cost, i, None);
        }
        let mut best = bound;
        let mut winner = None;
        let mut pops = 0u32;
        while let Some(Reverse((cost, node))) = s.queue.pop() {
            if pops & 255 == 0 && cancel.is_some_and(CancelToken::is_cancelled) {
                return Err(CANCELLED_ERR.into());
            }
            pops = pops.wrapping_add(1);
            if cost >= best {
                break;
            }
            let (known, origin, _) = s.visited[&node];
            if cost != known {
                continue;
            }
            for (i, &(target, tail)) in ends.iter().enumerate() {
                if node == target && cost.saturating_add(tail) < best {
                    best = cost + tail;
                    winner = Some((node, origin, i));
                }
            }
            if cost >= best {
                continue;
            }
            let leaf = self.root.leaf(node);
            let push = |s: &mut Frontier, to, w, kind| {
                let paid = if penalties.contains(&(node, to)) {
                    (w * 13 + 5) / 10
                } else {
                    w
                };
                if cost.saturating_add(paid) < best {
                    s.relax(
                        to,
                        cost + paid,
                        origin,
                        Some(Link {
                            from: node,
                            to,
                            cost: w,
                            kind,
                        }),
                    );
                }
            };
            let top = self.root.spans.len();
            let levels = match area {
                Area::Child(level, _) => level..=level,
                Area::Query(_) => 0..=top,
            };
            for level in levels {
                if let Area::Query(sets) = area {
                    if level < top && !sets[level].contains(&(leaf / self.root.spans[level])) {
                        continue;
                    }
                }
                if level == 0 {
                    let cell = self.cell(leaf)?;
                    for edge in cell.row(node) {
                        let e = &cell.edges[edge];
                        if matches!(area, Area::Child(_, id) if self.root.leaf(e.to) != id)
                            || !rules.allowed(e)
                        {
                            continue;
                        }
                        let Some(w) = rules.traffic_cost(leaf, e) else {
                            continue;
                        };
                        push(&mut s, e.to, w, Kind::Raw(Raw { leaf, edge }));
                    }
                } else {
                    let graph = self.overlay(level, leaf, rules.bucket)?;
                    for e in graph.row(node) {
                        if e.clique
                            && rules.dirty[level - 1].contains(&(leaf / self.root.spans[level - 1]))
                            || !e.clique && rules.dirty[0].contains(&leaf)
                        {
                            continue;
                        }
                        if !rules.admits(e.flags, e.limit) {
                            continue;
                        }
                        let kind = if e.clique {
                            Kind::Shortcut(level)
                        } else {
                            Kind::Crossing
                        };
                        push(&mut s, e.to, u64::from(e.cost), kind);
                    }
                }
            }
        }
        let Some((mut node, start, end)) = winner else {
            return Ok(None);
        };
        let mut links = Vec::new();
        while let Some(link) = s.visited[&node].2 {
            links.push(link);
            node = link.from;
        }
        links.reverse();
        let unpenalized_cost = starts[start]
            .1
            .saturating_add(ends[end].1)
            .saturating_add(links.iter().fold(0u64, |acc, l| acc.saturating_add(l.cost)));
        Ok(Some(Path {
            unpenalized_cost,
            start,
            end,
            links,
            same: false,
        }))
    }

    /// Expand one hierarchy level at a time. Independent shortcuts share an
    /// async HTTP/2 range-fetch wave.
    fn unpack(
        &self,
        rules: &Rules,
        links: &[Link],
        cancel: Option<&CancelToken>,
    ) -> Result<Vec<Raw>> {
        let mut current = links.to_vec();
        while current
            .iter()
            .any(|link| !matches!(link.kind, Kind::Raw(_)))
        {
            if cancel.is_some_and(CancelToken::is_cancelled) {
                return Err(CANCELLED_ERR.into());
            }
            let mut pending = Vec::new();
            if self.remote {
                let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                for edge in &current {
                    let leaf = self.root.leaf(edge.from);
                    match edge.kind {
                        Kind::Raw(_) => {}
                        Kind::Crossing | Kind::Shortcut(1) => {
                            if !cache.cells.contains_key(&leaf) {
                                pending.push(self.root.leaves[leaf].cell);
                            }
                        }
                        Kind::Shortcut(level) => {
                            let child = level - 1;
                            let id = leaf / self.root.spans[child];
                            if !cache.overlays.contains_key(&(child, id, rules.bucket)) {
                                let entry = self.root.overlays[child - 1]
                                    .get(id)
                                    .ok_or("Invalid shortcut cell")?;
                                pending.push(entry[rules.bucket]);
                            }
                        }
                    }
                }
            }
            self.prefetch(pending, cancel)?;
            let mut expanded = Vec::with_capacity(current.len());
            for edge in current {
                let leaf = self.root.leaf(edge.from);
                match edge.kind {
                    Kind::Raw(_) => expanded.push(edge),
                    Kind::Crossing => {
                        let cell = self.cell(leaf)?;
                        let i = cell
                            .row(edge.from)
                            .find(|&i| {
                                let e = &cell.edges[i];
                                e.to == edge.to && rules.cost(e) == edge.cost && rules.allowed(e)
                            })
                            .ok_or("Cannot recover a permitted graph crossing")?;
                        expanded.push(Link {
                            kind: Kind::Raw(Raw { leaf, edge: i }),
                            ..edge
                        });
                    }
                    Kind::Shortcut(level) => {
                        let key = ExpansionKey {
                            level,
                            from: edge.from,
                            to: edge.to,
                            cost: edge.cost,
                            bucket: rules.bucket,
                            mask: rules.mask,
                            vehicle: rules.vehicle,
                        };
                        if rules.live.is_empty() {
                            if let Some(saved) = self
                                .cache
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .expansions
                                .get(&key)
                            {
                                expanded.extend_from_slice(&saved);
                                if expanded.len() > 500_000 {
                                    return Err("Too many route segments".into());
                                }
                                continue;
                            }
                        }
                        let path = self
                            .shortest(
                                rules,
                                Area::Child(level - 1, leaf),
                                &[(edge.from, 0)],
                                &[(edge.to, 0)],
                                &FxHashSet::default(),
                                edge.cost + 1,
                                cancel,
                            )?
                            .ok_or("Cannot recover a permitted route shortcut")?;
                        if path.unpenalized_cost != edge.cost {
                            return Err("Route shortcut weight mismatch".into());
                        }
                        expanded.extend_from_slice(&path.links);
                        if rules.live.is_empty() {
                            self.cache
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .expansions
                                .insert(key, path.links);
                        }
                    }
                }
                if expanded.len() > 500_000 {
                    return Err("Too many route segments".into());
                }
            }
            current = expanded;
        }
        Ok(current
            .into_iter()
            .map(|edge| match edge.kind {
                Kind::Raw(raw) => raw,
                _ => unreachable!(),
            })
            .collect())
    }

    pub(super) fn route(
        &self,
        args: &Value,
        typed_live: Option<&FxHashMap<(u64, u64), LiveState>>,
        embed_mesh_json: bool,
        cancel: Option<&CancelToken>,
    ) -> Result<(Value, Vec<MeshEdge>)> {
        let mut rules = Rules::new(&self.root, args)?;
        let from = Point::parse(&args["from"])?;
        let to = Point::parse(&args["to"])?;
        let mut leaves = self.candidates(from);
        let ends = self.candidates(to);
        let live_entries = parse_live_entries(&self.root, &args["_live"], typed_live);
        // Prefetch endpoint cells+geom AND all live-referenced leaves (cells only)
        // BEFORE calling `apply_parsed_traffic` so cold-route live traffic is never dropped.
        self.prefetch_cells(leaves.iter().chain(&ends).copied(), true, cancel)?;
        if !live_entries.is_empty() {
            self.prefetch_cells_ext(
                live_entries.iter().map(|&(leaf, _, _)| leaf),
                true,
                false,
                cancel,
            )?;
        }
        let accuracy = args["accuracyMeters"]
            .as_f64()
            .unwrap_or(0.)
            .clamp(25., 60.);
        let start = rules.restrict(self.matches(from, &leaves)?, accuracy)?;
        let end = rules.restrict(self.matches(to, &ends)?, 25.)?;
        leaves.extend(ends);
        leaves.extend(start.iter().map(|s| self.root.leaf(s.edge.to)));
        {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            rules.apply_parsed_traffic(&cache, live_entries, &mut leaves);
        }
        let contexts: Vec<FxHashSet<usize>> = self
            .root
            .spans
            .iter()
            .map(|span| leaves.iter().map(|id| id / span).collect())
            .collect();
        let heading = args["fromHeading"].as_f64();
        let penalty = |s: &Snap, is_start: bool| {
            let angle = if is_start {
                heading.map_or(0., |h| {
                    ((s.bearing - h + 180.).rem_euclid(360.) - 180.).abs()
                })
            } else {
                0.
            };
            (s.extra * 10.).round() as u64
                + (((angle - 45.) / 90.).clamp(0., 1.) * 600.).round() as u64
        };
        let starts: Vec<_> = start
            .iter()
            .filter_map(|s| {
                let c = rules.traffic_cost(s.raw.leaf, &s.edge)?;
                Some((
                    s.edge.to,
                    (c as f64 * (1. - s.ratio)).round() as u64 + penalty(s, true),
                ))
            })
            .collect();
        let ends: Vec<_> = end
            .iter()
            .filter_map(|s| {
                let c = rules.traffic_cost(s.raw.leaf, &s.edge)?;
                Some((
                    s.edge.from,
                    (c as f64 * s.ratio).round() as u64 + penalty(s, false),
                ))
            })
            .collect();
        let mut direct = None;
        let mut limit = u64::MAX;
        for (i, a) in start.iter().enumerate() {
            for (j, b) in end.iter().enumerate() {
                if a.raw.leaf == b.raw.leaf && a.raw.edge == b.raw.edge && a.ratio <= b.ratio {
                    if let Some(edge_cost) = rules.traffic_cost(a.raw.leaf, &a.edge) {
                        let cost = (edge_cost as f64 * (b.ratio - a.ratio)).round() as u64
                            + penalty(a, true)
                            + penalty(b, false);
                        if cost < limit {
                            direct = Some(Path {
                                unpenalized_cost: cost,
                                start: i,
                                end: j,
                                links: vec![],
                                same: true,
                            });
                            limit = cost;
                        }
                    }
                }
            }
        }
        let mut penalties = FxHashSet::default();
        let best = self
            .shortest(
                &rules,
                Area::Query(&contexts),
                &starts,
                &ends,
                &penalties,
                limit,
                cancel,
            )?
            .or(direct)
            .ok_or("No route found for this vehicle and avoidance profile")?;
        let render = |path: &Path, is_primary: bool| -> Result<(Value, Vec<MeshEdge>)> {
            let raw = self.unpack(&rules, &path.links, cancel)?;
            self.prefetch_cells(raw.iter().map(|r| r.leaf), false, cancel)?;
            self.directions(
                &rules,
                &start[path.start],
                &end[path.end],
                &raw,
                path.same,
                is_primary,
                is_primary && embed_mesh_json,
                cancel,
            )
        };
        let (primary, mesh_edges) = render(&best, true)?;
        let mut alternatives = Vec::new();
        if !best.same {
            penalties.extend(best.links.iter().map(|l| (l.from, l.to)));
            for _ in 0..args["alternatives"].as_u64().unwrap_or(0).min(3) {
                let Some(alt) = self.shortest(
                    &rules,
                    Area::Query(&contexts),
                    &starts,
                    &ends,
                    &penalties,
                    u64::MAX,
                    cancel,
                )?
                else {
                    break;
                };
                // Count overlap BEFORE mutating penalties, and compare
                // unpenalized costs against the 1.6x (8/5) gate.
                let used = alt
                    .links
                    .iter()
                    .filter(|l| penalties.contains(&(l.from, l.to)))
                    .count();
                if alt.links.is_empty()
                    || used * 5 > alt.links.len() * 4
                    || alt.unpenalized_cost.saturating_mul(5)
                        > best.unpenalized_cost.saturating_mul(8)
                {
                    continue;
                }
                penalties.extend(alt.links.iter().map(|l| (l.from, l.to)));
                let (alt_value, _) = render(&alt, false)?;
                alternatives.push(alt_value);
            }
        }
        let live = if rules.live.is_empty() {
            Value::Null
        } else {
            json!({"provider":"pulsemesh","states":rules.live.len(),"applied":primary["liveApplied"],"adjustedSeconds":primary["adjustedSeconds"]})
        };
        Ok((
            json!({"profile":self.root.profile,"primary":primary,"alternatives":alternatives,"live":live}),
            mesh_edges,
        ))
    }
}
