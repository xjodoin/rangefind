//! Convert the chosen graph path into Wayfind's geometry, maneuvers, lane
//! guidance, speed-limit windows and charges. All distances are in metres.
use super::{search::Rules, *};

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
    // A similarly oriented branch on a through road is a fork, except
    // when the other arm is merely an off-ramp.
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

    pub(super) fn directions(
        &self,
        rules: &Rules,
        start: &Snap,
        end: &Snap,
        raw: &[Raw],
        same: bool,
    ) -> Result<Value> {
        let names = self.names()?;
        let mut steps: Vec<Step> = vec![];
        let mut geometry: Vec<[f64; 2]> = vec![start.at.array()];
        let mut speed_limits = vec![];
        let mut junctions = vec![];
        let mut previous_junction: Option<(u32, Point, f64)> = None;
        let mut last_limit = None;
        let mut previous: Option<(Edge, f64)> = None;
        let (mut meters, mut seconds, mut delay) = (0., 0., 0.);
        let mut exits = 0;
        let mut toll = false;
        let mut ferry = false;
        let mut currency = "";
        let mut cents = 0u64;
        let mut last_charge = 0;
        let mut applied = 0;
        let mut mesh_edges = Vec::new();
        // A snap is a point on an edge, not a vertex. Clip both endpoint
        // polylines, including when the entire route is on one edge.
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
        for (raw, head, tail) in path {
            let cell = self.cell(raw.leaf)?;
            let e = &cell.edges[raw.edge];
            let line = self.geometry(raw.leaf)?.oriented(e.geom)?;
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
            for &point in line.get(from..to).ok_or("Invalid snap order")? {
                append(point);
            }
            if let Some(s) = tail {
                append(s.at);
            }
            let begin = head.map_or(0., |s| s.ratio);
            let finish = tail.map_or(1., |s| s.ratio);
            let portion = (finish - begin).max(0.);
            let length = f64::from(e.dm) * portion / 10.;
            let mut time = (rules.cost(e) as f64 * portion).round() / 10.;
            let live = rules.traffic_cost(raw.leaf, e);
            if live > rules.cost(e) {
                applied += 1;
                delay += (live as f64 * portion).round() / 10. - time;
            }
            if mesh_edges.len() < 384 {
                let (midpoint, bearing) = along(&line, 0.5);
                mesh_edges.push(self.describe(
                    raw.leaf,
                    e,
                    line.clone(),
                    midpoint,
                    0.,
                    0.5,
                    bearing,
                ));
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
                let conditional=condition.map(|(speed,[days,start,end,first,last])|json!({"limitKmh":speed,"days":days,"startMinute":start,"endMinute":end,"monthStart":first,"monthEnd":last}));
                speed_limits
                    .push(json!({"atMeters":meters,"limitKmh":e.speed,"conditional":conditional}));
                last_limit = Some((e.speed, e.condition));
            }
            if e.junction != 0 {
                let index = ((e.junction >> 3) as usize).min(line.len() - 1);
                let kind = e.junction & 7;
                let p = line[index];
                let along = index as f64 / (line.len() - 1) as f64;
                let position =
                    ((meters + (along - begin) * f64::from(e.dm) / 10.) * 10.).round() / 10.;
                let duplicate = previous_junction.is_some_and(|(k, point, d)| {
                    (k == kind || kind == 5) && position - d <= 90. && point.distance(p) < 45.
                });
                if !duplicate && along >= begin && along <= finish {
                    junctions
                        .push(json!({"kind":kind,"lat":p.0/1e7,"lon":p.1/1e7,"atMeters":position}));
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
                if let Some(next) = self.cache.borrow().cells.get(&self.root.leaf(e.to)) {
                    if next.row(e.to).any(|i| next.edges[i].flags & 1 == 0) {
                        exits += 1;
                    }
                }
            } else {
                exits = 0
            }
            let name = names.get(e.name as usize).map_or("", String::as_str);
            let bearing = line[0].bearing(line[1], line[0].cos());
            let (fork, ends) = if let Some((prev, incoming)) = &previous {
                self.branch(raw, e, prev, *incoming, bearing)?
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
                let approach = previous.as_ref().map(|(v, _)| v);
                let access = approach.map_or(&[][..], |e| e.access.as_slice());
                let access = if access.iter().any(|v| *v != 0) {
                    access
                } else {
                    &[]
                };
                let panel = approach
                    .and_then(|e| e.lane_sign.checked_sub(1))
                    .and_then(|id| self.root.lanes.get(id as usize));
                let destinations: Vec<_> = panel
                    .filter(|v| !v.is_empty())
                    .map(|v| v.split('|').collect())
                    .unwrap_or_default();
                let data = json!({"name":name,"at":at,"roadClass":self.class(e),
                    "lanes":approach.map_or(&[][..],|e|e.lanes.as_slice()),"laneAccess":access,
                    "laneDestinations":destinations,"laneReach":approach.map_or(0,|e|e.reach),"endOfRoad":ends,
                    "roundabout":circle,"roundaboutExit":0,"ref":"","exitRef":"","destination":"","destinationRef":"","network":""});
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
                e.clone(),
                line[line.len() - 2].bearing(line[line.len() - 1], line[0].cos()),
            ));
            meters += length;
            seconds += time;
        }
        let charges=(toll||ferry).then(||json!({"toll":toll,"ferry":ferry,"cents":(cents>0).then_some(cents),"currency":currency}));
        let steps: Vec<_> = steps.into_iter().map(Step::finish).collect();
        let stats = self.cache.borrow();
        Ok(
            json!({"seconds":seconds,"distanceMeters":meters,"from":start.info(),"to":end.info(),
            "adjustedSeconds":(applied>0).then_some(seconds+delay),"liveApplied":applied,"charges":charges,
            "bucket":self.root.buckets[rules.bucket].name,"geometry":geometry,"steps":steps,"speedLimits":speed_limits,
            "junctions":junctions,"_meshEdges":mesh_edges,"profile":self.root.profile,"stats":{"httpRequests":stats.requests,"bytesFetched":stats.bytes}}),
        )
    }
}
