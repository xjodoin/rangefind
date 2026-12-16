//! Defensive readers for the public rfroutegraph-v1 range format.
use super::{Point, Result};
use flate2::read::GzDecoder;
use std::io::Read;

pub(super) fn inflate(data: &[u8], expected: Option<u32>) -> Result<Vec<u8>> {
    let limit = expected.unwrap_or(64 << 20).min(64 << 20);
    let mut bytes = Vec::new();
    GzDecoder::new(data)
        .take(u64::from(limit) + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > limit as usize || expected.is_some_and(|n| n as usize != bytes.len()) {
        return Err("Invalid route graph member length".into());
    }
    Ok(bytes)
}

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn open(data: &'a [u8], magic: &[u8], versions: &[u32]) -> Result<(Self, u32)> {
        let mut r = Reader(
            data.strip_prefix(magic)
                .ok_or("Invalid route graph magic")?,
        );
        let version = r.num()?;
        if !versions.contains(&version) {
            return Err(format!("Unsupported route graph block version {version}"));
        }
        Ok((r, version))
    }
    fn end(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err("Trailing route graph bytes".into())
        }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (bytes, tail) = self.0.split_at_checked(n).ok_or("Truncated route graph")?;
        self.0 = tail;
        Ok(bytes)
    }
    fn wide(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..63).step_by(7) {
            let b = self.take(1)?[0];
            value |= u64::from(b & 127) << shift;
            if b < 128 {
                return Ok(value);
            }
        }
        Err("Invalid route graph integer".into())
    }
    fn num(&mut self) -> Result<u32> {
        self.wide()?
            .try_into()
            .map_err(|_| "Oversized graph integer".into())
    }
    fn size(&mut self) -> Result<usize> {
        Ok(self.num()? as usize)
    }
    fn count(&mut self) -> Result<usize> {
        let n = self.size()?;
        if n > self.0.len() || n > 8_000_000 {
            return Err("Invalid route graph count".into());
        }
        Ok(n)
    }
    fn delta(&mut self) -> Result<i64> {
        let v = self.wide()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }
    fn add(&mut self, base: u32) -> Result<u32> {
        u32::try_from(i64::from(base) + self.delta()?).map_err(|_| "Invalid route node".into())
    }
    fn string(&mut self) -> Result<String> {
        let n = self.size()?;
        std::str::from_utf8(self.take(n)?)
            .map(str::to_owned)
            .map_err(|_| "Invalid graph string".into())
    }
    fn list<T>(&mut self, f: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut values = Vec::new();
        let mut f = f;
        for _ in 0..self.count()? {
            values.push(f(self)?)
        }
        Ok(values)
    }
    fn ptr(&mut self, shard: usize) -> Result<Ptr> {
        Ok(Ptr {
            shard,
            pack: self.size()?,
            offset: self.wide()?,
            length: self.num()?,
            raw: self.num()?,
            hash: self.take(32)?.try_into().unwrap(),
        })
    }
    fn window(&mut self) -> Result<[u32; 5]> {
        Ok([
            self.num()?,
            self.num()?,
            self.num()?,
            self.num()?,
            self.num()?,
        ])
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Ptr {
    pub shard: usize,
    pub pack: usize,
    pub offset: u64,
    pub length: u32,
    pub raw: u32,
    pub hash: [u8; 32],
}
pub(super) struct Leaf {
    pub first: u32,
    pub count: u32,
    pub bounds: [f64; 4],
    pub cell: Ptr,
    pub geom: Ptr,
}
pub(super) struct Bucket {
    pub name: String,
    pub rules: Vec<[u8; 3]>,
    pub factors: Vec<u32>,
}
pub(super) struct Root {
    pub hash: String,
    pub count: u32,
    pub profile: String,
    pub classes: Vec<String>,
    pub conditions: Vec<(u32, [u32; 5])>,
    pub signs: Vec<[String; 5]>,
    pub limits: Vec<[u32; 4]>,
    pub charges: Vec<(u32, String)>,
    pub lanes: Vec<String>,
    pub bans: Vec<[u32; 5]>,
    pub buckets: Vec<Bucket>,
    pub shards: Vec<Vec<String>>,
    pub leaves: Vec<Leaf>,
    pub spans: Vec<usize>,
    pub overlays: Vec<Vec<Vec<Ptr>>>,
    pub sliced: bool,
    pub names: String,
}
impl Root {
    pub fn read(data: &[u8]) -> Result<Self> {
        let (mut r, version) = Reader::open(data, b"RFRT", &[11, 12])?;
        if r.string()? != "rfroutegraph-v1" {
            return Err("Unsupported route graph format".into());
        }
        let hash = r.string()?;
        let count = r.num()?;
        let _edges = r.num()?;
        let mut spans = vec![1usize];
        for _ in 0..r.count()? {
            let next = spans
                .last()
                .unwrap()
                .checked_mul(r.size()?)
                .ok_or("Invalid fanout")?;
            if next == 0 || spans.len() > 24 {
                return Err("Invalid route hierarchy".into());
            }
            spans.push(next);
        }
        let profile = r.string()?;
        let classes = r.list(Reader::string)?;
        let conditions = r.list(|r| Ok((r.num()?, r.window()?)))?;
        let signs = r.list(|r| {
            Ok([
                r.string()?,
                r.string()?,
                r.string()?,
                r.string()?,
                r.string()?,
            ])
        })?;
        let limits = r.list(|r| Ok([r.num()?, r.num()?, r.num()?, r.num()?]))?;
        let charges = r.list(|r| Ok((r.num()?, r.string()?)))?;
        let lanes = r.list(Reader::string)?;
        let bans = r.list(Reader::window)?;
        let buckets = r.list(|r| {
            Ok(Bucket {
                name: r.string()?,
                rules: r.list(|r| Ok(r.take(3)?.try_into().unwrap()))?,
                factors: r.list(Reader::num)?,
            })
        })?;
        if buckets.is_empty() {
            return Err("No route buckets".into());
        }
        let shards = r.list(|r| {
            let _id = r.string()?;
            let dir = r.string()?;
            r.list(|r| {
                let name = r.string()?;
                Ok(if dir.is_empty() {
                    name
                } else {
                    format!("{dir}/{name}")
                })
            })
        })?;
        let mut expected = 0;
        let leaves = r.list(|r| {
            let first = r.num()?;
            let n = r.num()?;
            if first != expected {
                return Err("Invalid route node order".into());
            }
            expected = first.checked_add(n).ok_or("Invalid route node count")?;
            let lat = r.delta()? as f64;
            let max_lat = lat + r.num()? as f64;
            let lon = r.delta()? as f64;
            let max_lon = lon + r.num()? as f64;
            let shard = r.size()?;
            Ok(Leaf {
                first,
                count: n,
                bounds: [lat, max_lat, lon, max_lon],
                cell: r.ptr(shard)?,
                geom: r.ptr(shard)?,
            })
        })?;
        if leaves.is_empty() || count != expected || count == 0 {
            return Err("Invalid route leaves".into());
        }
        let ptrs = |r: &mut Reader<'_>, shard| {
            (0..buckets.len())
                .map(|_| r.ptr(shard))
                .collect::<Result<Vec<_>>>()
        };
        let mut overlays = r.list(|r| {
            r.list(|r| {
                let _first = r.num()?;
                let _n = r.num()?;
                let shard = r.size()?;
                ptrs(r, shard)
            })
        })?;
        if overlays.len() + 1 != spans.len() {
            return Err("Invalid route hierarchy depth".into());
        }
        let sliced = version >= 12 && r.num()? == 1;
        let top = r.size()?;
        overlays.push(if sliced {
            r.list(|r| {
                let _first = r.num()?;
                let _n = r.num()?;
                ptrs(r, top)
            })?
        } else {
            vec![ptrs(&mut r, top)?]
        });
        let names = r.string()?;
        r.end()?;
        Ok(Self {
            hash,
            count,
            profile,
            classes,
            conditions,
            signs,
            limits,
            charges,
            lanes,
            bans,
            buckets,
            shards,
            leaves,
            spans,
            overlays,
            sliced,
            names,
        })
    }
    pub fn leaf(&self, node: u32) -> usize {
        self.leaves
            .partition_point(|l| l.first <= node)
            .saturating_sub(1)
    }
    pub fn path(&self, p: &Ptr) -> Result<&str> {
        self.shards
            .get(p.shard)
            .and_then(|s| s.get(p.pack))
            .map(String::as_str)
            .ok_or_else(|| "Missing route pack".into())
    }
}
#[derive(Clone)]
pub(super) struct Edge {
    pub from: u32,
    pub to: u32,
    pub cost: u32,
    pub dm: u32,
    pub name: u32,
    pub class: u32,
    pub junction: u32,
    pub speed: u32,
    pub condition: u32,
    pub sign: u32,
    pub limit: u32,
    pub ban: u32,
    pub charge: u32,
    pub lane_sign: u32,
    pub reach: u32,
    pub flags: u32,
    pub lanes: Vec<u32>,
    pub access: Vec<u32>,
    pub geom: u32,
}
pub(super) struct Cell {
    pub first: u32,
    pub offsets: Vec<usize>,
    pub edges: Vec<Edge>,
}
impl Cell {
    pub fn read(data: &[u8], id: usize, root: &Root) -> Result<(Self, Option<Geometry>)> {
        let (mut r, version) = Reader::open(data, b"RFRC", &[14, 15])?;
        let leaf = &root.leaves[id];
        let (cell, first, count) = (r.size()?, r.num()?, r.num()?);
        if cell != id || first != leaf.first || count != leaf.count {
            return Err("Invalid route cell".into());
        }
        let compact = version == 15;
        if compact != (leaf.cell == leaf.geom) {
            return Err("Invalid route geometry pointer".into());
        }
        let (lat, lon) = (r.delta()?, r.delta()?);
        let widths = r.take(2)?;
        let mut column = |width: u8, base: i64| -> Result<Vec<i64>> {
            if !matches!(width, 1 | 2 | 4) {
                return Err("Invalid coordinate width".into());
            }
            let w = usize::from(width);
            let raw = r.take(w.checked_mul(count as usize).ok_or("Invalid cell size")?)?;
            if !compact {
                return Ok(vec![]);
            }
            Ok(raw
                .chunks_exact(w)
                .map(|bytes| {
                    let mut v = [0; 4];
                    v[..w].copy_from_slice(bytes);
                    base + i64::from(u32::from_le_bytes(v))
                })
                .collect())
        };
        let lats = column(widths[0], lat)?;
        let lons = column(widths[1], lon)?;
        let coord = |id: u32| {
            let slot = (id - first) as usize;
            Point(lats[slot] as f64, lons[slot] as f64)
        };
        let mut endpoints = Vec::new();
        let n = r.count()?;
        if count as usize > r.0.len() || n > 500_000 {
            return Err("Invalid route cell counts".into());
        }
        let mut offsets = vec![0];
        let mut edges = Vec::new();
        for from in first..first + count {
            for _ in 0..r.count()? {
                let to = r.add(from)?;
                if to >= root.count || edges.len() >= n {
                    return Err("Invalid route edge".into());
                }
                let mut e = Edge {
                    from,
                    to,
                    cost: r.num()?,
                    dm: r.num()?,
                    name: r.num()?,
                    class: r.num()?,
                    junction: r.num()?,
                    speed: r.num()?,
                    condition: r.num()?,
                    sign: r.num()?,
                    limit: r.num()?,
                    ban: r.num()?,
                    charge: r.num()?,
                    lane_sign: r.num()?,
                    reach: r.num()?,
                    flags: r.num()?,
                    lanes: r.list(Reader::num)?,
                    access: vec![],
                    geom: 0,
                };
                for _ in 0..e.lanes.len() {
                    e.access.push(r.num()?)
                }
                let external = if to < first || to >= first + count {
                    Some((r.delta()?, r.delta()?))
                } else {
                    None
                };
                let code = r.num()?;
                e.geom = if compact {
                    let index = endpoints
                        .len()
                        .checked_sub((code >> 1) as usize)
                        .ok_or("Invalid shape reference")?;
                    if code < 2 {
                        let a = coord(from);
                        let b = match external {
                            Some((dy, dx)) => Point(a.0 + dy as f64, a.1 + dx as f64),
                            None => coord(to),
                        };
                        endpoints.push(if code == 0 { (a, b) } else { (b, a) });
                    }
                    2 * index as u32 + (code & 1)
                } else {
                    code
                };
                edges.push(e);
            }
            offsets.push(edges.len());
        }
        if n != edges.len() {
            return Err("Incomplete route cell".into());
        }
        let geometry = if compact {
            let mut lines = Vec::with_capacity(endpoints.len());
            for (mut last, end) in endpoints {
                let n = r.count()?;
                if n > r.0.len() / 2 {
                    return Err("Truncated shape".into());
                }
                let mut line = Vec::with_capacity(n + 2);
                line.push(last);
                for _ in 0..n {
                    last.0 += r.delta()? as f64;
                    last.1 += r.delta()? as f64;
                    line.push(last);
                }
                line.push(end);
                if line.iter().any(|p| p.0.abs() > 9e8 || p.1.abs() > 18e8) {
                    return Err("Invalid shape coordinate".into());
                }
                lines.push(line);
            }
            Some(Geometry(lines))
        } else {
            None
        };
        r.end()?;
        Ok((
            Self {
                first,
                offsets,
                edges,
            },
            geometry,
        ))
    }
    pub fn row(&self, node: u32) -> std::ops::Range<usize> {
        let i = node.wrapping_sub(self.first) as usize;
        if i >= self.offsets.len() - 1 {
            0..0
        } else {
            self.offsets[i]..self.offsets[i + 1]
        }
    }
}

pub(super) struct Geometry(Vec<Vec<Point>>);
impl Geometry {
    pub fn read(data: &[u8], id: usize, profile: &str) -> Result<Self> {
        let (mut r, version) = Reader::open(data, b"RFRP", &[1, 2])?;
        if r.size()? != id {
            return Err("Invalid geometry id".into());
        }
        if version == 1 {
            return Ok(Self(Self::lines(r)?));
        }
        let bit = match profile {
            "car" => 1,
            "bike" => 2,
            "foot" => 4,
            _ => return Err("Unknown geometry profile".into()),
        };
        let mut lines = Vec::new();
        for mask in 1..=7 {
            let size = r.size()?;
            let stream = r.take(size)?;
            if size != 0 && (mask & bit) != 0 {
                lines.extend(Self::lines(Reader(stream))?);
            }
        }
        r.end()?;
        Ok(Self(lines))
    }
    fn lines(mut r: Reader<'_>) -> Result<Vec<Vec<Point>>> {
        let mut origin = Point(0., 0.);
        let lines = r.list(|r| {
            let mut last = origin;
            let points = r.list(|r| {
                last.0 += r.delta()? as f64;
                last.1 += r.delta()? as f64;
                if last.0.abs() > 9e8 || last.1.abs() > 18e8 {
                    return Err("Invalid route coordinate".into());
                }
                Ok(last)
            })?;
            origin = *points.first().ok_or("Empty geometry")?;
            Ok(points)
        })?;
        r.end()?;
        Ok(lines)
    }
    pub fn points(&self, reference: u32) -> Result<&[Point]> {
        self.0
            .get((reference >> 1) as usize)
            .map(Vec::as_slice)
            .ok_or_else(|| "Missing geometry".into())
    }
    pub fn oriented(&self, reference: u32) -> Result<Vec<Point>> {
        let mut points = self.points(reference)?.to_vec();
        if reference & 1 != 0 {
            points.reverse();
        }
        Ok(points)
    }
}
#[derive(Clone, Copy)]
pub(super) struct ArcEdge {
    pub to: u32,
    pub cost: u32,
    pub clique: bool,
    pub limit: u32,
    pub flags: u32,
}
pub(super) struct Overlay {
    nodes: Vec<u32>,
    offsets: Vec<usize>,
    edges: Vec<ArcEdge>,
}
impl Overlay {
    pub fn read(data: &[u8], sliced: bool, max: u32) -> Result<Self> {
        let (mut r, version) = if sliced {
            Reader::open(data, b"RFTS", &[1, 2])?
        } else {
            Reader::open(data, b"RFRO", &[3, 4])?
        };
        let _ = (r.num()?, r.num()?);
        let n = r.count()?;
        let mut nodes = Vec::new();
        let mut last = 0u32;
        let mut next = |r: &mut Reader<'_>, nodes: &mut Vec<u32>| -> Result<()> {
            last = last.checked_add(r.num()?).ok_or("Invalid node delta")?;
            if last >= max {
                return Err("Invalid overlay node".into());
            }
            nodes.push(last);
            Ok(())
        };
        if !sliced {
            for _ in 0..n {
                next(&mut r, &mut nodes)?;
            }
        }
        let count = r.count()?;
        let compact = version == if sliced { 2 } else { 4 };
        let mut predictor = if compact { vec![0u32; 4096] } else { vec![] };
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0);
        let mut edges = Vec::with_capacity(count);
        for i in 0..n {
            if sliced {
                next(&mut r, &mut nodes)?;
            }
            let source = if sliced { nodes[i] } else { i as u32 };
            let mut target = source;
            let mut delta = 0i64;
            for _ in 0..r.count()? {
                target = r.add(if compact { target } else { source })?;
                let to = if sliced {
                    target
                } else {
                    *nodes.get(target as usize).ok_or("Invalid overlay index")?
                };
                if to >= max || edges.len() >= count {
                    return Err("Invalid overlay row".into());
                }
                let (cost, clique, limit, flags) = if compact {
                    let prior = &mut predictor[target as usize & 4095];
                    delta = delta
                        .checked_add(r.delta()?)
                        .ok_or("Invalid shortcut delta")?;
                    *prior = u32::try_from(
                        i64::from(*prior)
                            .checked_add(delta)
                            .ok_or("Invalid shortcut cost")?,
                    )
                    .map_err(|_| "Invalid shortcut cost")?;
                    let tag = r.num()?;
                    (
                        *prior,
                        tag & 1 != 0,
                        if tag & 2 != 0 { r.num()? } else { 0 },
                        tag >> 2,
                    )
                } else {
                    let packed = r.num()?;
                    (packed >> 1, packed & 1 != 0, r.num()?, r.num()?)
                };
                edges.push(ArcEdge {
                    to,
                    cost,
                    clique,
                    limit,
                    flags,
                });
            }
            offsets.push(edges.len());
        }
        if edges.len() != count {
            return Err("Invalid overlay count".into());
        }
        r.end()?;
        Ok(Self {
            nodes,
            offsets,
            edges,
        })
    }
    pub fn row(&self, node: u32) -> &[ArcEdge] {
        match self.nodes.binary_search(&node) {
            Ok(i) => &self.edges[self.offsets[i]..self.offsets[i + 1]],
            Err(_) => &[],
        }
    }
}
