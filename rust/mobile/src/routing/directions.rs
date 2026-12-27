//! Convert the chosen graph path into Wayfind's geometry, maneuvers, lane
//! guidance, speed-limit windows and charges. All distances are in metres.
use super::{search::Rules, *};
use crate::io::CancelToken;

struct Step {
    data: Value,
    meters: f64,
    seconds: f64,
    limits: Vec<(u32, f64)>,
}

impl Step {
    fn add(
        &mut self,
        meters: f64,
        seconds: f64,
        speed: u32,
        sign: Option<&[String; 5]>,
        exits: u32,
    ) {
        self.meters += meters;
        self.seconds += seconds;
        if speed != 0 {
            if let Some((_, sum)) = self.limits.iter_mut().find(|(n, _)| *n == speed) {
                *sum += meters
            } else {
                self.limits.push((speed, meters))
            }
        }
        if let Some([road, exit, dest_ref, dest, net]) = sign {
            let v = &mut self.data;
            if (v["ref"] == ""
                && v["exitRef"] == ""
                && v["destinationRef"] == ""
                && v["destination"] == "")
                || (!exit.is_empty() && v["exitRef"] == "")
            {
                v["ref"] = json!(road);
                v["exitRef"] = json!(exit);
                v["destinationRef"] = json!(dest_ref);
                v["destination"] = json!(dest);
                v["network"] = json!(net);
            }
        }
        if exits > 0 {
            self.data["roundaboutExit"] = json!(exits);
        }
    }

    fn finish(mut self) -> Value {
        let mut best = (0, 0.);
        for limit in self.limits {
            if limit.1 > best.1 {
                best = limit
            }
        }
        self.data["meters"] = json!(self.meters);
        self.data["seconds"] = json!(self.seconds);
        self.data["speedLimitKmh"] = json!(best.0);
        self.data
    }
}

fn active(
    [days, start, end, first, last]: [u32; 5],
    (month, weekday, minute): (u32, u32, u32),
) -> bool {
    let in_month = if first <= last {
        month >= first && month <= last
    } else {
        month >= first || month <= last
    };
    in_month && days & (1 << ((weekday + 6) % 7)) != 0 && minute >= start && minute < end
}

fn angle(a: f64, b: f64) -> f64 {
    ((a - b + 180.).rem_euclid(360.) - 180.).abs()
}

impl Graph {
    fn class(&self, e: &Edge) -> &str {
        self.root
            .classes
            .get(e.class as usize)
            .map_or("", String::as_str)
    }

    fn branch(
        &self,
        raw: Raw,
        e: &Edge,
        previous: &Edge,
        incoming: f64,
        outgoing: f64,
    ) -> Result<(bool, bool)> {
        let cell = self.cell(raw.leaf)?;
        let geom = self.geometry(raw.leaf)?;
        let mut fork = false;
        let mut ends = true;
        for i in cell.row(e.from) {
            let other = &cell.edges[i];
            if other.to == previous.from {
                continue;
            }
            let line = geom.oriented(other.geom)?;
            if line.len() < 2 {
                continue;
            }
            let bearing = line[0].bearing(line[1], line[0].cos());
            if angle(incoming, bearing) <= 30. {
                ends = false
            }
            if other.to != e.to
                && angle(outgoing, bearing) <= 50.
                && (self.class(e).ends_with("_link") || !self.class(other).ends_with("_link"))
            {
                fork = true
            }
        }
        Ok((fork, ends))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn directions(
        &self,
        rules: &Rules,
        start: &Snap,
        end: &Snap,
        raw: &[Raw],
        same: bool,
        collect_mesh_edges: bool,
        embed_mesh_json: bool,
        cancel: Option<&CancelToken>,
    ) -> Result<(Value, Vec<MeshEdge>)> {
        let names = self.names()?;
        let mut steps: Vec<Step> = vec![];
        let mut geometry: Vec<[f64; 2]> = vec![start.at.array()];
        let mut speed_limits = vec![];
        let mut junctions = vec![];
        let mut previous_junction: Option<(u32, Point, f64)> = None;
        let mut last_limit = None;
        let mut previous: Option<(Raw, Edge, f64)> = None;
        let (mut meters, mut seconds, mut delay) = (0., 0., 0.);
        let mut exits = 0;
        let mut toll = false;
        let mut ferry = false;
        let mut currency = "";
        let mut cents = 0u64;
        let mut last_charge = 0;
        let mut applied = 0;
        let mut mesh_edges = Vec::new();
        let mut mesh_json = Vec::new();

        let mut path = Vec::with_capacity(raw.len() + 2);
        if same {
            path.push((start.raw, Some(start), Some(end)));
        } else {
            if start.ratio < 1. {
                path.push((start.raw, Some(start), None));
            }
            path.extend(raw.iter().map(|r| (*r, None, None)));
            if end.ratio > 0. {
                path.push((end.raw, None, Some(end)));
            }
        }

        // Prefetch any uncached destination leaves for roundabout edges so
        // exit counts stay accurate across leaf boundaries.
        if self.remote {
            let mut circle_leaves = Vec::new();
            for &(r, _, _) in &path {
                let cell = self.cell(r.leaf)?;
                let e = &cell.edges[r.edge];
                if e.flags & 1 != 0 {
                    circle_leaves.push(self.root.leaf(e.to));
                }
            }
            if !circle_leaves.is_empty() {
                self.prefetch_cells_ext(circle_leaves.into_iter(), true, false, cancel)?;
            }
        }

        for (raw, head, tail) in path {
            let cell = self.cell(raw.leaf)?;
            let e = cell.edges[raw.edge];
            let geom = self.geometry(raw.leaf)?;
            let line = geom.oriented(e.geom)?;
            if line.len() < 2 {
                return Err("Invalid edge geometry".into());
            }
            let at = geometry.len() - 1;
            let from = head.map_or(0, |s| s.segment + 1);
            let to = tail.map_or(line.len(), |s| s.segment + 1);
            let mut append = |point: Point| {
                let xy = point.array();
                if geometry.last() != Some(&xy) {
                    geometry.push(xy);
                }
            };
            for point in line.slice_iter(from..to).ok_or("Invalid snap order")? {
                append(point);
            }
            if let Some(s) = tail {
                append(s.at);
            }
            let begin = head.map_or(0., |s| s.ratio);
            let finish = tail.map_or(1., |s| s.ratio);
            let portion = (finish - begin).max(0.);
            let length = f64::from(e.dm) * portion / 10.;
            let base_cost = rules.cost(&e);
            let mut time = (base_cost as f64 * portion).round() / 10.;
            if rules.has_live(raw.leaf, &e) {
                if let Some(live) = rules.traffic_cost(raw.leaf, &e) {
                    if live != base_cost {
                        applied += 1;
                        delay += (live as f64 * portion).round() / 10. - time;
                    }
                }
            }
            if collect_mesh_edges && mesh_edges.len() < 384 {
                let step = line.len().div_ceil(256).max(1);
                let pts: Vec<(f64, f64)> = line
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| i % step == 0 || i + 1 == line.len())
                    .map(|(_, p)| (p.lat_f64(), p.lon_f64()))
                    .collect();
                let cell_xy = self.leaf_topic_cell(raw.leaf);
                let free = if e.cost > 0 {
                    f64::from(e.dm) * 3.6 / f64::from(e.cost)
                } else {
                    0.0
                };
                let road_class = self.class(&e).to_owned();
                if embed_mesh_json {
                    let (midpoint, bearing) = along(line, 0.5);
                    mesh_json.push(self.describe(
                        raw.leaf, &e, line, midpoint, 0., 0.5, bearing,
                    ));
                }
                mesh_edges.push(MeshEdge {
                    leaf: raw.leaf as u64,
                    geom: u64::from(e.geom),
                    cell: cell_xy,
                    points: pts,
                    meters: f64::from(e.dm) / 10.0,
                    freeflow_kmh: free,
                    road_class,
                });
            }
            let condition = e
                .condition
                .checked_sub(1)
                .and_then(|id| self.root.conditions.get(id as usize));
            if let Some(&(limit, window)) = condition {
                if limit > 0 && limit < e.speed && active(window, rules.now) {
                    time *= f64::from(e.speed) / f64::from(limit);
                }
            }
            if last_limit != Some((e.speed, e.condition)) {
                let conditional = condition.map(|(speed, [days, start, end, first, last])| {
                    json!({"limitKmh":speed,"days":days,"startMinute":start,"endMinute":end,"monthStart":first,"monthEnd":last})
                });
                speed_limits.push(
                    json!({"atMeters":meters,"limitKmh":e.speed,"conditional":conditional}),
                );
                last_limit = Some((e.speed, e.condition));
            }
            if e.junction != 0 {
                let index = ((e.junction >> 3) as usize).min(line.len() - 1);
                let kind = e.junction & 7;
                let p = line[index];
                let frac = index as f64 / (line.len() - 1) as f64;
                let position =
                    ((meters + (frac - begin) * f64::from(e.dm) / 10.) * 10.).round() / 10.;
                let duplicate = previous_junction.is_some_and(|(k, point, d)| {
                    (k == kind || kind == 5) && position - d <= 90. && point.distance(p) < 45.
                });
                if !duplicate && frac >= begin && frac <= finish {
                    junctions.push(
                        json!({"kind":kind,"lat":p.lat_f64(),"lon":p.lon_f64(),"atMeters":position}),
                    );
                    previous_junction = Some((kind, p, position));
                }
            }
            toll |= e.flags & 2 != 0;
            ferry |= e.flags & 4 != 0;
            if e.charge != last_charge && e.charge != 0 {
                if let Some((price, iso)) = self.root.charges.get(e.charge as usize - 1) {
                    cents += u64::from(*price);
                    if currency.is_empty() {
                        currency = iso;
                    }
                }
            }
            last_charge = e.charge;
            let circle = e.flags & 1 != 0;
            if circle {
                // Load `e.to`'s leaf if not yet cached so exit counts across
                // leaf boundaries stay accurate.
                if let Ok(next) = self.cell(self.root.leaf(e.to)) {
                    if next.row(e.to).any(|i| next.edges[i].flags & 1 == 0) {
                        exits += 1;
                    }
                }
            } else {
                exits = 0
            }
            let name = names.get(e.name as usize).map_or("", String::as_str);
            let bearing = line[0].bearing(line[1], line[0].cos());
            let (fork, ends) = if let Some((_, prev, incoming)) = &previous {
                self.branch(raw, &e, prev, *incoming, bearing)?
            } else {
                (false, false)
            };
            let merge = steps.last().is_some_and(|last| {
                if tail.is_some() && length < 10. && !circle {
                    return true;
                }
                !fork && last.data["roundabout"] == circle && (circle || last.data["name"] == name)
            });
            if !merge {
                let (lanes_vec, access_vec, destinations, lane_reach): (
                    Vec<u8>,
                    Vec<u8>,
                    Vec<&str>,
                    u32,
                ) = if let Some((prev_raw, prev_e, _)) = &previous {
                    let prev_cell = self.cell(prev_raw.leaf)?;
                    let ls = prev_cell.lanes(prev_raw.edge).to_vec();
                    let acc = prev_cell.lane_access(prev_raw.edge);
                    let acc = if acc.iter().any(|&v| v != 0) {
                        acc.to_vec()
                    } else {
                        vec![]
                    };
                    let panel = prev_e
                        .lane_sign
                        .checked_sub(1)
                        .and_then(|id| self.root.lanes.get(id as usize));
                    let dests = panel
                        .filter(|v| !v.is_empty())
                        .map(|v| v.split('|').collect())
                        .unwrap_or_default();
                    (ls, acc, dests, prev_e.reach)
                } else {
                    (vec![], vec![], vec![], 0)
                };
                let data = json!({
                    "name": name, "at": at, "roadClass": self.class(&e),
                    "lanes": lanes_vec, "laneAccess": access_vec,
                    "laneDestinations": destinations, "laneReach": lane_reach,
                    "endOfRoad": ends, "roundabout": circle, "roundaboutExit": 0,
                    "ref": "", "exitRef": "", "destination": "", "destinationRef": "", "network": ""
                });
                steps.push(Step {
                    data,
                    meters: 0.,
                    seconds: 0.,
                    limits: vec![],
                });
            }
            let sign = e
                .sign
                .checked_sub(1)
                .and_then(|id| self.root.signs.get(id as usize));
            steps
                .last_mut()
                .unwrap()
                .add(length, time, e.speed, sign, exits);
            previous = Some((
                raw,
                e,
                line[line.len() - 2].bearing(line[line.len() - 1], line[0].cos()),
            ));
            meters += length;
            seconds += time;
        }
        let charges = (toll || ferry).then(|| {
            json!({"toll":toll,"ferry":ferry,"cents":(cents>0).then_some(cents),"currency":currency})
        });
        let steps: Vec<_> = steps.into_iter().map(Step::finish).collect();
        let stats = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = json!({
            "seconds": seconds, "distanceMeters": meters, "from": start.info(), "to": end.info(),
            "adjustedSeconds": (applied > 0).then_some(seconds + delay), "liveApplied": applied,
            "charges": charges, "bucket": self.root.buckets[rules.bucket].name,
            "geometry": geometry, "steps": steps, "speedLimits": speed_limits,
            "junctions": junctions, "profile": self.root.profile,
            "stats": {"httpRequests": stats.requests, "bytesFetched": stats.bytes}
        });
        if embed_mesh_json {
            out["_meshEdges"] = Value::Array(mesh_json);
        }
        Ok((out, mesh_edges))
    }
}
