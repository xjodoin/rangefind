//! Defensive readers for the public rfroutegraph-v1 range format.
use super::{Point, Result};
use flate2::read::GzDecoder;
use std::{io::Read, sync::OnceLock};

pub(super) fn inflate(data: &[u8], expected: Option<u32>) -> Result<Vec<u8>> {
    let limit = expected.unwrap_or(64 << 20).min(64 << 20);
    let mut bytes = Vec::new();
    if let Some(n) = expected {
        bytes.reserve_exact((n as usize).min(64 << 20));
    }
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

#[derive(Clone, Copy)]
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
    pub geom: u32,
}

pub(super) struct Cell {
    pub first: u32,
    pub offsets: Vec<usize>,
    pub edges: Vec<Edge>,
    /// Flat CSR lane arrays matching `route_graph.js` (zero per-edge Vec allocs).
    pub lane_offsets: Vec<u32>,
    pub lane_masks: Vec<u8>,
    pub lane_access: Vec<u8>,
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
        let mut column = |width: u8, base: i64| -> Result<Vec<i32>> {
            if !matches!(width, 1 | 2 | 4) {
                return Err("Invalid coordinate width".into());
            }
            let w = usize::from(width);
            let raw = r.take(w.checked_mul(count as usize).ok_or("Invalid cell size")?)?;
            if !compact {
                return Ok(vec![]);
            }
            raw.chunks_exact(w)
                .map(|bytes| {
                    let mut v = [0; 4];
                    v[..w].copy_from_slice(bytes);
                    i32::try_from(base + i64::from(u32::from_le_bytes(v)))
                        .map_err(|_| "Invalid shape coordinate".into())
                })
                .collect()
        };
        let lats = column(widths[0], lat)?;
        let lons = column(widths[1], lon)?;
        let coord = |id: u32| {
            let slot = (id - first) as usize;
            Point([lats[slot], lons[slot]])
        };
        let mut endpoints = Vec::new();
        let n = r.count()?;
        if count as usize > r.0.len() || n > 500_000 {
            return Err("Invalid route cell counts".into());
        }
        let mut offsets = Vec::with_capacity(count as usize + 1);
        offsets.push(0);
        let mut edges = Vec::with_capacity(n);
        let mut lane_offsets = Vec::with_capacity(n + 1);
        lane_offsets.push(0);
        let mut lane_masks = Vec::new();
        let mut lane_access = Vec::new();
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
                    geom: 0,
                };
                let lane_count = r.count()?;
                for _ in 0..lane_count {
                    lane_masks.push((r.num()? & 0xff) as u8);
                }
                for _ in 0..lane_count {
                    lane_access.push((r.num()? & 0xff) as u8);
                }
                lane_offsets.push(lane_masks.len() as u32);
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
                            Some((dy, dx)) => Point::from_i64(
                                i64::from(a.0[0]) + dy,
                                i64::from(a.0[1]) + dx,
                            )?,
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
                    let lat = i64::from(last.0[0]) + r.delta()?;
                    let lon = i64::from(last.0[1]) + r.delta()?;
                    last = Point::from_i64(lat, lon)?;
                    line.push(last);
                }
                line.push(end);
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
                lane_offsets,
                lane_masks,
                lane_access,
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

    pub fn lanes(&self, edge_idx: usize) -> &[u8] {
        let Some(&start) = self.lane_offsets.get(edge_idx) else {
            return &[];
        };
        let Some(&end) = self.lane_offsets.get(edge_idx + 1) else {
            return &[];
        };
        self.lane_masks
            .get(start as usize..end as usize)
            .unwrap_or(&[])
    }

    pub fn lane_access(&self, edge_idx: usize) -> &[u8] {
        let Some(&start) = self.lane_offsets.get(edge_idx) else {
            return &[];
        };
        let Some(&end) = self.lane_offsets.get(edge_idx + 1) else {
            return &[];
        };
        self.lane_access
            .get(start as usize..end as usize)
            .unwrap_or(&[])
    }
}

/// Zero-copy oriented view over a polyline slice.
#[derive(Clone, Copy)]
pub(super) struct Oriented<'a> {
    pts: &'a [Point],
    rev: bool,
}

impl<'a> Oriented<'a> {
    #[inline]
    pub fn len(&self) -> usize {
        self.pts.len()
    }
    #[inline]
    pub fn last(&self) -> Option<Point> {
        if self.rev {
            self.pts.first().copied()
        } else {
            self.pts.last().copied()
        }
    }
    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = Point> + '_ {
        let len = self.pts.len();
        (0..len).map(move |i| {
            if self.rev {
                self.pts[len - 1 - i]
            } else {
                self.pts[i]
            }
        })
    }
    #[inline]
    pub fn slice_iter(&self, range: std::ops::Range<usize>) -> Option<impl Iterator<Item = Point> + '_> {
        if range.start > range.end || range.end > self.pts.len() {
            return None;
        }
        let pts = self.pts;
        let rev = self.rev;
        let len = pts.len();
        Some(range.map(move |i| if rev { pts[len - 1 - i] } else { pts[i] }))
    }
}

impl std::ops::Index<usize> for Oriented<'_> {
    type Output = Point;
    #[inline]
    fn index(&self, index: usize) -> &Self::Output {
        let idx = if self.rev {
            self.pts.len() - 1 - index
        } else {
            index
        };
        &self.pts[idx]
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
        let mut origin = (0i64, 0i64);
        let lines = r.list(|r| {
            let (mut lat, mut lon) = origin;
            let points = r.list(|r| {
                lat += r.delta()?;
                lon += r.delta()?;
                Point::from_i64(lat, lon)
            })?;
            let first = *points.first().ok_or("Empty geometry")?;
            origin = (i64::from(first.0[0]), i64::from(first.0[1]));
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
    pub fn oriented(&self, reference: u32) -> Result<Oriented<'_>> {
        let pts = self.points(reference)?;
        Ok(Oriented {
            pts,
            rev: reference & 1 != 0,
        })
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

#[derive(Clone, Copy)]
pub(super) struct RevArcEdge {
    pub from: u32,
    pub cost: u32,
    pub clique: bool,
    pub limit: u32,
    pub flags: u32,
}

pub(super) struct RevOverlay {
    nodes: Vec<u32>,
    offsets: Vec<usize>,
    edges: Vec<RevArcEdge>,
}

impl RevOverlay {
    fn build(overlay: &Overlay) -> Self {
        let mut pairs: Vec<(u32, RevArcEdge)> = Vec::with_capacity(overlay.edges.len());
        for (i, &from) in overlay.nodes.iter().enumerate() {
            for e in &overlay.edges[overlay.offsets[i]..overlay.offsets[i + 1]] {
                pairs.push((
                    e.to,
                    RevArcEdge {
                        from,
                        cost: e.cost,
                        clique: e.clique,
                        limit: e.limit,
                        flags: e.flags,
                    },
                ));
            }
        }
        pairs.sort_unstable_by_key(|(to, _)| *to);
        let mut nodes = Vec::new();
        let mut offsets = Vec::new();
        let mut edges = Vec::with_capacity(pairs.len());
        for (to, rev_edge) in pairs {
            if nodes.last() != Some(&to) {
                nodes.push(to);
                offsets.push(edges.len());
            }
            edges.push(rev_edge);
        }
        offsets.push(edges.len());
        Self {
            nodes,
            offsets,
            edges,
        }
    }

    pub fn row(&self, node: u32) -> &[RevArcEdge] {
        match self.nodes.binary_search(&node) {
            Ok(i) => &self.edges[self.offsets[i]..self.offsets[i + 1]],
            Err(_) => &[],
        }
    }
}

pub(super) struct Overlay {
    nodes: Vec<u32>,
    offsets: Vec<usize>,
    edges: Vec<ArcEdge>,
    rev: OnceLock<RevOverlay>,
}

impl Overlay {
    pub fn read(data: &[u8], sliced: bool, max: u32, predictor: &mut Vec<u32>) -> Result<Self> {
        let (mut r, version) = if sliced {
            Reader::open(data, b"RFTS", &[1, 2])?
        } else {
            Reader::open(data, b"RFRO", &[3, 4])?
        };
        let _ = (r.num()?, r.num()?);
        let n = r.count()?;
        let mut nodes = Vec::with_capacity(n);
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
        if compact {
            if predictor.len() != 4096 {
                predictor.resize(4096, 0);
            } else {
                predictor.fill(0);
            }
        }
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
            rev: OnceLock::new(),
        })
    }

    pub fn row(&self, node: u32) -> &[ArcEdge] {
        match self.nodes.binary_search(&node) {
            Ok(i) => &self.edges[self.offsets[i]..self.offsets[i + 1]],
            Err(_) => &[],
        }
    }

    pub fn rev_row(&self, node: u32) -> &[RevArcEdge] {
        self.rev.get_or_init(|| RevOverlay::build(self)).row(node)
    }
}
