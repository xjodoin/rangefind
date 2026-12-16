//! Hierarchical edge search. At a query's endpoints we can follow raw
//! edges. Elsewhere the graph exposes only crossings and shortcuts through
//! child cells. Re-run each chosen shortcut one level down to recover roads.
use super::*;
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet},
};

pub(super) struct Rules<'a> {
    root: &'a Root,
    pub bucket: usize,
    mask: u32,
    live: HashMap<(usize, u32), f64>,
    dirty: Vec<HashSet<usize>>,
    vehicle: [u32; 4],
    shut: HashSet<u32>,
    pub now: (u32, u32, u32),
}
fn clock(value: &Value) -> Result<(u32, u32, u32)> {
    let stamp: libc::time_t = if value.is_null() {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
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
    // parse_date interprets an ISO date-time without a zone as UTC.
    // The mobile UI uses it for local wall time. Keep those fields intact,
    // but convert explicit instants (and ISO date-only values) to local time.
    let wall_time = value.as_str().is_some_and(|s| {
        let s = s.trim();
        matches!(s.as_bytes().get(10), Some(b'T' | b't' | b' '))
            && s[11..].contains(':')
            && !s[11..].contains(['+', '-', 'Z', 'z'])
    });
    // SAFETY: the libc calls receive an immutable time_t and a distinct,
    // writable tm, read only after the function reports success.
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
        let mut shut = HashSet::new();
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
        Ok(Self {
            root,
            bucket,
            mask,
            vehicle,
            shut,
            live: HashMap::new(),
            dirty: vec![HashSet::new(); root.spans.len()],
            now: clock(&args["departAt"])?,
        })
    }
    fn apply_traffic(&mut self, cache: &Cache, data: &Value, leaves: &mut Vec<usize>) {
        let Some(states) = data.as_object() else {
            return;
        };
        for (segment, speed) in states {
            let Some(kmh) = speed.as_f64().filter(|n| n.is_finite() && *n >= 0.) else {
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
            let leaf = leaf as usize;
            let Some(cell) = cache.cells.get(&leaf) else {
                continue;
            };
            if !cell.edges.iter().any(|e| e.geom == geom) {
                continue;
            }
            if self.dirty[0].len() >= 24 && !self.dirty[0].contains(&leaf) {
                continue;
            }
            self.live.insert((leaf, geom), kmh);
            for (dirty, span) in self.dirty.iter_mut().zip(&self.root.spans) {
                dirty.insert(leaf / span);
            }
            leaves.push(leaf);
        }
    }
    pub fn traffic_cost(&self, leaf: usize, e: &Edge) -> u64 {
        let base = self.cost(e);
        match self.live.get(&(leaf, e.geom)) {
            None => base,
            Some(kmh) => base.max((f64::from(e.dm) * 3.6 / kmh.max(0.5)).round() as u64),
        }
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
// Cache immutable child links, never a route or a live cost. Bucket
// determines both class factors and bans. All remaining static access
// restrictions participate in the key. Dirty traffic bypasses this table.
#[derive(Hash, Eq, PartialEq)]
struct ExpansionKey {
    level: usize,
    from: u32,
    to: u32,
    cost: u64,
    bucket: usize,
    mask: u32,
    vehicle: [u32; 4],
}
#[derive(Default)]
pub(super) struct Expansions {
    paths: HashMap<ExpansionKey, Box<[Link]>>,
    links: usize,
}
impl Expansions {
    fn insert(&mut self, key: ExpansionKey, links: Vec<Link>) {
        if links.is_empty() || links.len() > 4096 {
            return;
        }
        if self.paths.len() >= 1024 || self.links + links.len() > 16384 {
            self.paths.clear();
            self.links = 0;
        }
        self.links += links.len();
        self.paths.insert(key, links.into_boxed_slice());
    }
}

#[derive(Default)]
struct Search {
    queue: BinaryHeap<Reverse<(u64, u32)>>,
    // Each node retains its original starting snap and best predecessor.
    visited: HashMap<u32, (u64, usize, Option<Link>)>,
}
impl Search {
    fn relax(&mut self, to: u32, cost: u64, origin: usize, link: Option<Link>) {
        if self.visited.get(&to).is_none_or(|prev| cost < prev.0) {
            self.visited.insert(to, (cost, origin, link));
            self.queue.push(Reverse((cost, to)));
        }
    }
}
type Pair = (u32, u32);
type Seed = (u32, u64);
struct Path {
    cost: u64,
    start: usize,
    end: usize,
    links: Vec<Link>,
    same: bool,
}
enum Area<'a> {
    Query(&'a [HashSet<usize>]),
    Child(usize, usize),
}
impl Graph {
    fn shortest(
        &self,
        rules: &Rules,
        area: Area,
        starts: &[Seed],
        ends: &[Seed],
        penalties: &HashSet<Pair>,
        bound: u64,
    ) -> Result<Option<Path>> {
        let mut s = Search::default();
        for (i, &(node, cost)) in starts.iter().enumerate() {
            s.relax(node, cost, i, None);
        }
        let mut best = bound;
        let mut winner = None;
        while let Some(Reverse((cost, node))) = s.queue.pop() {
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
            let push = |s: &mut Search, to, w, kind| {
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
                    )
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
                        if matches!(area,Area::Child(_,id) if self.root.leaf(e.to)!=id)
                            || !rules.allowed(e)
                        {
                            continue;
                        }
                        push(
                            &mut s,
                            e.to,
                            rules.traffic_cost(leaf, e),
                            Kind::Raw(Raw { leaf, edge }),
                        );
                    }
                } else {
                    let graph = self.overlay(level, leaf, rules.bucket)?;
                    for e in graph.row(node) {
                        // A shortcut priced before a slowdown cannot bypass the
                        // updated child graph. Crossings from dirty raw cells
                        // must also use that cell's live metric.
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
        Ok(Some(Path {
            cost: best,
            start,
            end,
            links,
            same: false,
        }))
    }
    /// Expand one hierarchy level at a time. Independent shortcuts
    /// share a range-fetch wave, with direct graph reads still available
    /// when the batch's memory budget is exhausted.
    fn unpack(&self, rules: &Rules, links: &[Link]) -> Result<Vec<Raw>> {
        let mut current = links.to_vec();
        while current
            .iter()
            .any(|link| !matches!(link.kind, Kind::Raw(_)))
        {
            let mut pending = Vec::new();
            if self.remote {
                let cache = self.cache.borrow();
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
            self.prefetch(pending)?;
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
                            if let Some(saved) = self.cache.borrow().expansions.paths.get(&key) {
                                expanded.extend_from_slice(saved);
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
                                &HashSet::new(),
                                edge.cost + 1,
                            )?
                            .ok_or("Cannot recover a permitted route shortcut")?;
                        if path.cost != edge.cost {
                            return Err("Route shortcut weight mismatch".into());
                        }
                        expanded.extend_from_slice(&path.links);
                        if rules.live.is_empty() {
                            self.cache.borrow_mut().expansions.insert(key, path.links);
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
    pub(super) fn route(&self, args: &Value) -> Result<Value> {
        let mut rules = Rules::new(&self.root, args)?;
        let from = Point::parse(&args["from"])?;
        let to = Point::parse(&args["to"])?;
        let mut leaves = self.candidates(from);
        let ends = self.candidates(to);
        self.prefetch_cells(leaves.iter().chain(&ends).copied(), true)?;
        let accuracy = args["accuracyMeters"]
            .as_f64()
            .unwrap_or(0.)
            .clamp(25., 60.);
        let start = rules.restrict(self.matches(from, &leaves)?, accuracy)?;
        let end = rules.restrict(self.matches(to, &ends)?, 25.)?;
        leaves.extend(ends);
        leaves.extend(start.iter().map(|s| self.root.leaf(s.edge.to)));
        rules.apply_traffic(&self.cache.borrow(), &args["_live"], &mut leaves);
        let contexts: Vec<_> = self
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
            .map(|s| {
                (
                    s.edge.to,
                    (rules.traffic_cost(s.raw.leaf, &s.edge) as f64 * (1. - s.ratio)).round()
                        as u64
                        + penalty(s, true),
                )
            })
            .collect();
        let ends: Vec<_> = end
            .iter()
            .map(|s| {
                (
                    s.edge.from,
                    (rules.traffic_cost(s.raw.leaf, &s.edge) as f64 * s.ratio).round() as u64
                        + penalty(s, false),
                )
            })
            .collect();
        let mut direct = None;
        let mut limit = u64::MAX;
        for (i, a) in start.iter().enumerate() {
            for (j, b) in end.iter().enumerate() {
                if a.raw.leaf == b.raw.leaf && a.raw.edge == b.raw.edge && a.ratio <= b.ratio {
                    let cost = (rules.traffic_cost(a.raw.leaf, &a.edge) as f64
                        * (b.ratio - a.ratio))
                        .round() as u64
                        + penalty(a, true)
                        + penalty(b, false);
                    if cost < limit {
                        direct = Some(Path {
                            cost,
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
        let mut penalties = HashSet::new();
        let best = self
            .shortest(
                &rules,
                Area::Query(&contexts),
                &starts,
                &ends,
                &penalties,
                limit,
            )?
            .or(direct)
            .ok_or("No route found for this vehicle and avoidance profile")?;
        let render = |path: &Path| -> Result<Value> {
            let raw = self.unpack(&rules, &path.links)?;
            self.prefetch_cells(raw.iter().map(|r| r.leaf), false)?;
            self.directions(&rules, &start[path.start], &end[path.end], &raw, path.same)
        };
        let primary = render(&best)?;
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
                )?
                else {
                    break;
                };
                let used = alt
                    .links
                    .iter()
                    .filter(|l| !penalties.insert((l.from, l.to)))
                    .count();
                if alt.links.is_empty()
                    || used * 5 > alt.links.len() * 4
                    || alt.cost.saturating_mul(5) > best.cost.saturating_mul(8)
                {
                    continue;
                }
                alternatives.push(render(&alt)?);
            }
        }
        let live = if rules.live.is_empty() {
            Value::Null
        } else {
            json!({"provider":"pulsemesh","states":rules.live.len(),"applied":primary["liveApplied"],"adjustedSeconds":primary["adjustedSeconds"]})
        };
        Ok(
            json!({"profile":self.root.profile,"primary":primary,"alternatives":alternatives,"live":live}),
        )
    }
}
