use super::*;

#[derive(Clone)]
pub(super) struct Road {
    pub key: Key,
    pub cell: Cell,
    pub geometry: Vec<(f64, f64)>,
    pub meters: f64,
    pub free: f64,
    pub class: String,
}
impl Road {
    pub fn from_mesh_edge(edge: MeshEdge) -> Self {
        Self {
            key: (edge.leaf, edge.geom),
            cell: edge.cell,
            geometry: edge.points,
            meters: edge.meters,
            free: edge.freeflow_kmh,
            class: edge.road_class,
        }
    }
    pub fn from(v: &Value) -> Option<Self> {
        let mut id = v["segment"].as_str()?.split('/');
        let leaf = id.next()?.parse::<u32>().ok()?;
        let line = id.next()?.parse::<u32>().ok()?;
        let dir = id.next()?.parse::<u32>().ok()?;
        if dir > 1 || id.next().is_some() {
            return None;
        }
        let geom = line.checked_mul(2)?.checked_add(dir)?;
        let cell = (v["cellX"].as_u64()?, v["cellY"].as_u64()?);
        if cell.0 >= 32768 || cell.1 >= 32768 {
            return None;
        }
        let points = v["geometry"].as_array()?;
        if points.len() < 2 || points.len() > 65536 {
            return None;
        }
        let step = points.len().div_ceil(256);
        let geometry = points
            .iter()
            .enumerate()
            .filter(|(i, _)| i % step == 0 || i + 1 == points.len())
            .map(|(_, p)| Some((p[0].as_f64()?, p[1].as_f64()?)))
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            key: (leaf.into(), geom.into()),
            cell,
            geometry,
            meters: v["meters"].as_f64()?,
            free: v["freeflowKmh"].as_f64()?,
            class: v["roadClass"].as_str()?.to_owned(),
        })
    }
    pub fn segment(&self) -> String {
        format!("{}/{}/{}", self.key.0, self.key.1 >> 1, self.key.1 & 1)
    }
    pub fn accepts(&self, sample: &Sample) -> bool {
        if sample.key != self.key
            || matches!(
                self.class.as_str(),
                "service"
                    | "driveway"
                    | "parking_aisle"
                    | "track"
                    | "living_street"
                    | "pedestrian"
                    | "footway"
            )
        {
            return false;
        }
        if let Detail::Speed { speed, meters, .. } = sample.detail {
            let cap = match self.class.as_str() {
                "motorway" => 140.,
                "trunk" => 130.,
                "primary" => 110.,
                "secondary" => 100.,
                "tertiary" => 90.,
                "residential" | "unclassified" => 70.,
                _ => 50.,
            };
            if kmh(speed) > cap * 1.15 {
                return false;
            }
            if meters != 0
                && self.meters > 0.
                && (meters as f64 - self.meters).abs() > 0.2 * self.meters
            {
                return false;
            }
        }
        true
    }
    pub fn locate(&self, ratio: u64) -> (f64, f64) {
        let distance = |p: &[(f64, f64)]| {
            let dy = p[1].0 - p[0].0;
            let dx = (p[1].1 - p[0].1) * p[0].0.to_radians().cos();
            dx.hypot(dy)
        };
        let mut remain = self.geometry.windows(2).map(distance).sum::<f64>() * ratio as f64 / 4095.;
        for line in self.geometry.windows(2) {
            let len = distance(line);
            if remain <= len && len > 0. {
                let t = remain / len;
                return (
                    line[0].0 + t * (line[1].0 - line[0].0),
                    line[0].1 + t * (line[1].1 - line[0].1),
                );
            }
            remain -= len;
        }
        *self.geometry.last().unwrap()
    }
}

pub(super) struct Row {
    pub trust: i32,
    pub reviewed: bool,
    pub peer: String,
    pub sample: Sample,
    pub forwarded: bool,
    pub contradicted: u64,
}
pub(super) struct Aggregate {
    pub speed: u8,
    pub age: u64,
    pub count: usize,
    pub confidence: f64,
}
pub(super) fn kmh(bin: u8) -> f64 {
    5. * f64::from(bin) + 2.5
}
fn freshness(age: u64) -> f64 {
    (1000. * (-(age as f64) / 60.).exp()).round() / 1000.
}
pub(super) fn aggregate<'a>(
    rows: impl Iterator<Item = &'a Row>,
    now: u64,
) -> Option<Aggregate> {
    // Count a bonded delivery peer at most once per segment. A flood from
    // one vouching relay must not make a single observation look unanimous.
    let mut votes = BTreeMap::new();
    for row in rows.filter(|r| r.sample.until > now) {
        if let Detail::Speed { speed, quality, .. } = row.sample.detail {
            let weight = [0., 0.25, 0.4, 0.55, 0.7, 0.8, 0.9, 1.][quality as usize]
                * freshness(now.saturating_sub(row.sample.time))
                * f64::from(row.trust);
            votes.insert(&row.peer, (speed, row.sample.id, weight, row.sample.time));
        }
    }
    let mut votes: Vec<_> = votes.into_values().collect();
    let count = votes.len();
    if count < 2 {
        return None;
    }
    votes.sort_by_key(|v| (v.0, v.1));
    let total = votes.iter().map(|v| v.2).sum::<f64>();
    let mut cumulative = 0.;
    let speed = votes
        .iter()
        .find(|v| {
            cumulative += v.2;
            2. * cumulative >= total
        })?
        .0;
    let agree = votes
        .iter()
        .filter(|v| v.0.abs_diff(speed) <= 1)
        .map(|v| v.2)
        .sum::<f64>()
        / total;
    let age = now.saturating_sub(votes.iter().map(|v| v.3).max()?);
    let confidence = agree * (count.min(6) as f64 / 6.) * freshness(age);
    Some(Aggregate {
        speed,
        count,
        age,
        confidence: if count < 3 {
            confidence.min(0.3)
        } else {
            confidence
        },
    })
}
pub(super) fn display(road: &Road, agg: &Aggregate) -> Value {
    let speed = kmh(agg.speed);
    let ratio = (road.free > 0.).then(|| speed / road.free);
    let level = match ratio {
        None => "unknown",
        Some(r) if r <= 0.25 => "stopped",
        Some(r) if r <= 0.5 => "heavy",
        Some(r) if r <= 0.75 => "slow",
        _ => "free",
    };
    json!({"segment":road.segment(),"points":road.geometry,"speedKmh":speed,"freeflowKmh":road.free,
        "ratio":ratio,"level":level,"reports":agg.count,"confidence":agg.confidence,"ageSeconds":agg.age})
}
pub(super) struct Incident {
    pub reports: u64,
    pub confirms: u64,
    pub refutes: u64,
    pub score: i64,
    pub sources: u64,
    pub ratio: u64,
    pub age: u64,
}
impl Incident {
    pub fn display(&self, road: &Road, kind: usize) -> Value {
        let (lat, lon) = road.locate(self.ratio);
        let key = format!("{}/{}", road.key.0, road.key.1);
        let (name, _, penalty) = TYPES[kind - 1];
        json!({"key":format!("{key}|{kind}"),"segment":road.segment(),"segKey":key,
            "type":kind,"typeName":name,"appliesBoth":both(kind),"informational":penalty==0,"lat":lat,"lon":lon,
            "score":self.score as f64/1000.,"sources":self.sources,"reports":self.reports,"confirms":self.confirms,
            "refutes":self.refutes,"tier":if self.score>=3000{"shown"}else{"hint"},"ageSeconds":self.age})
    }
}
pub(super) fn incidents<'a>(
    rows: impl Iterator<Item = &'a Row>,
    now: u64,
) -> BTreeMap<usize, Incident> {
    let mut by_type: BTreeMap<usize, BTreeMap<&str, &Row>> = BTreeMap::new();
    for row in rows.filter(|r| r.sample.until > now && r.sample.time + 600 >= now) {
        if let Detail::Incident { kind, .. } = row.sample.detail {
            by_type.entry(kind).or_default().insert(&row.peer, row);
        }
    }
    let mut result = BTreeMap::new();
    for (kind, votes) in by_type {
        let mut i = Incident {
            reports: 0,
            confirms: 0,
            refutes: 0,
            score: 0,
            sources: votes.len() as u64,
            ratio: 0,
            age: 600,
        };
        let mut direct = false;
        for row in votes.values() {
            if let Detail::Incident {
                polarity, ratio, ..
            } = row.sample.detail
            {
                direct |= !row.forwarded;
                i.score += i64::from(row.trust) * (if polarity == 3 { -2 } else { 1 });
                i.age = i.age.min(now.saturating_sub(row.sample.time));
                match polarity {
                    1 => {
                        i.reports += 1;
                        i.ratio = ratio
                    }
                    2 => i.confirms += 1,
                    _ => i.refutes += 1,
                }
            }
        }
        i.score = i.score.min(i.sources as i64 * 1000);
        if !direct {
            i.score = i.score.min(1000)
        }
        if i.score >= 1000 && i.reports > 0 {
            result.insert(kind, i);
        }
    }
    result
}
