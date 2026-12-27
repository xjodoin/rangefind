//! Shortest-path shortcuts in CSR cells.
//! Uses SoA scratch buffers (hot `(dist, stamp)` separated from cold
//! `(limits, flags, witnessed, gen, boundary_done)`), touched-node reset,
//! `const HAS_LIMITS: bool` specialization, Rayon parallelism across boundary
//! vertices and cells, checked `u32` shortcut emission, duplicate-boundary
//! validation, and deterministic witness + `(flags, limits)` tie handling.
use crate::err;
use napi::{
    bindgen_prelude::{Uint32Array, Uint8Array},
    Result,
};
use napi_derive::napi;
use rayon::prelude::*;

#[derive(Clone, Copy, Default)]
struct HeapItem {
    dist: u64,
    node: u32,
    gen: u32,
}

trait Queue: Default {
    fn clear(&mut self);
    fn push(&mut self, item: HeapItem);
    fn pop(&mut self) -> Option<HeapItem>;
}

#[derive(Default)]
struct MinHeap(Vec<HeapItem>);
impl Queue for MinHeap {
    #[inline]
    fn clear(&mut self) {
        self.0.clear();
    }
    #[inline]
    fn push(&mut self, item: HeapItem) {
        let mut i = self.0.len();
        self.0.push(item);
        while i > 0 {
            let p = (i - 1) / 2;
            if self.0[p].dist <= item.dist {
                break;
            }
            self.0[i] = self.0[p];
            i = p;
        }
        self.0[i] = item;
    }
    #[inline]
    fn pop(&mut self) -> Option<HeapItem> {
        let root = *self.0.first()?;
        let last = self.0.pop()?;
        if !self.0.is_empty() {
            let mut i = 0;
            while 2 * i + 1 < self.0.len() {
                let mut c = i * 2 + 1;
                if c + 1 < self.0.len() && self.0[c + 1].dist < self.0[c].dist {
                    c += 1;
                }
                if self.0[c].dist >= last.dist {
                    break;
                }
                self.0[i] = self.0[c];
                i = c;
            }
            self.0[i] = last;
        }
        Some(root)
    }
}

struct Radix {
    buckets: [Vec<HeapItem>; 65],
    last: u64,
}
impl Default for Radix {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| Vec::new()),
            last: 0,
        }
    }
}
impl Queue for Radix {
    #[inline]
    fn clear(&mut self) {
        self.last = 0;
        for q in &mut self.buckets {
            q.clear();
        }
    }
    #[inline]
    fn push(&mut self, x: HeapItem) {
        let i = 64 - (x.dist ^ self.last).leading_zeros() as usize;
        self.buckets[i].push(x);
    }
    #[inline]
    fn pop(&mut self) -> Option<HeapItem> {
        if self.buckets[0].is_empty() {
            let k = self.buckets.iter().position(|b| !b.is_empty())?;
            let mut queue = std::mem::take(&mut self.buckets[k]);
            self.last = queue.iter().map(|x| x.dist).min()?;
            for x in queue.drain(..) {
                self.push(x);
            }
            self.buckets[k] = queue;
        }
        self.buckets[0].pop()
    }
}

#[derive(Clone, Copy, Default)]
struct HotNode {
    dist: u64,
    stamp: u32,
}

#[derive(Clone, Copy, Default)]
struct ColdNode {
    limits: [u32; 4],
    gen: u32,
    boundary_done: bool,
    flags: u8,
    witnessed: bool,
}

struct Scratch<Q: Queue> {
    heap: Q,
    hot: Vec<HotNode>,
    cold: Vec<ColdNode>,
    touched: Vec<u32>,
}

impl<Q: Queue> Scratch<Q> {
    fn new(n: usize) -> Self {
        Self {
            heap: Q::default(),
            hot: vec![HotNode::default(); n],
            cold: vec![ColdNode::default(); n],
            touched: Vec::new(),
        }
    }

    #[inline]
    fn reset(&mut self) {
        for t in self.touched.drain(..) {
            let idx = t as usize;
            self.hot[idx].stamp = 0;
            self.cold[idx].boundary_done = false;
        }
        self.heap.clear();
    }
}

#[inline]
fn combine_limits(mut limits: [u32; 4], edge_limits: &[u32]) -> [u32; 4] {
    for j in 0..4 {
        let y = edge_limits[j];
        if limits[j] == 0 || (y != 0 && y < limits[j]) {
            limits[j] = y;
        }
    }
    limits
}

struct Cell<'a> {
    rows: &'a [u32],
    targets: &'a [u32],
    weights: &'a [u32],
    boundary: &'a [u32],
    is_boundary: Vec<bool>,
    flags: &'a [u8],
    limits: &'a [u32],
    radix: bool,
}

fn validate_cell<'a>(
    rows: &'a [u32],
    targets: &'a [u32],
    weights: &'a [u32],
    boundary: &'a [u32],
    flags: &'a [u8],
    limits: &'a [u32],
    radix: bool,
) -> Result<Cell<'a>> {
    let n = rows.len().saturating_sub(1);
    let m = targets.len();
    if rows.first() != Some(&0)
        || rows.last().copied().map(|v| v as usize) != Some(m)
        || rows.windows(2).any(|a| a[0] > a[1])
        || m != weights.len()
        || m != flags.len()
        || (!limits.is_empty() && limits.len() != 4 * m)
        || boundary.len() < 2
        || targets.iter().any(|&x| x as usize >= n)
    {
        return Err(err("Invalid route cell columns"));
    }
    let mut is_boundary = vec![false; n];
    for &v in boundary {
        let idx = v as usize;
        if idx >= n {
            return Err(err("Invalid route cell columns"));
        }
        if is_boundary[idx] {
            return Err(err("Duplicate boundary vertex"));
        }
        is_boundary[idx] = true;
    }
    Ok(Cell {
        rows,
        targets,
        weights,
        boundary,
        is_boundary,
        flags,
        limits,
        radix,
    })
}

impl Cell<'_> {
    fn run_source<Q: Queue, const HAS_LIMITS: bool>(
        &self,
        src: u32,
        scratch: &mut Scratch<Q>,
        out: &mut Vec<u32>,
    ) -> Result<()> {
        scratch.reset();
        let su = src as usize;
        scratch.hot[su] = HotNode { dist: 0, stamp: 1 };
        scratch.cold[su] = ColdNode::default();
        scratch.touched.push(src);
        scratch.heap.push(HeapItem {
            dist: 0,
            node: src,
            gen: 0,
        });

        let mut left = self.boundary.len() - 1;
        let mut max_boundary_dist = 0u64;

        while let Some(item) = scratch.heap.pop() {
            let u = item.node as usize;
            let hot_u = scratch.hot[u];
            let cold_u = scratch.cold[u];
            if item.dist != hot_u.dist || item.gen != cold_u.gen {
                continue;
            }
            // Wait until distance strictly exceeds the farthest settled boundary
            // vertex so zero-weight equal-cost witness paths finish propagating.
            if left == 0 && item.dist > max_boundary_dist {
                break;
            }
            let through = item.node != src && self.is_boundary[u];
            if through && !cold_u.boundary_done {
                scratch.cold[u].boundary_done = true;
                left -= 1;
                if item.dist > max_boundary_dist {
                    max_boundary_dist = item.dist;
                }
            }
            let witness = cold_u.witnessed || through;
            let edge_start = self.rows[u] as usize;
            let edge_end = self.rows[u + 1] as usize;
            for e in edge_start..edge_end {
                let target = self.targets[e];
                let tu = target as usize;
                let next = item.dist.saturating_add(self.weights[e] as u64);
                let old_hot = &mut scratch.hot[tu];
                if old_hot.stamp == 0 || next < old_hot.dist {
                    if old_hot.stamp == 0 {
                        scratch.touched.push(target);
                        old_hot.stamp = 1;
                    }
                    old_hot.dist = next;
                    let limits = if HAS_LIMITS {
                        combine_limits(cold_u.limits, &self.limits[4 * e..4 * e + 4])
                    } else {
                        [0; 4]
                    };
                    let old_cold = &mut scratch.cold[tu];
                    let gen = old_cold.gen.wrapping_add(1);
                    old_cold.limits = limits;
                    old_cold.flags = cold_u.flags | self.flags[e];
                    old_cold.witnessed = witness;
                    old_cold.gen = gen;
                    scratch.heap.push(HeapItem {
                        dist: next,
                        node: target,
                        gen,
                    });
                } else if next == old_hot.dist {
                    let old_cold = &mut scratch.cold[tu];
                    let cand_flags = cold_u.flags | self.flags[e];
                    let cand_limits = if HAS_LIMITS {
                        combine_limits(cold_u.limits, &self.limits[4 * e..4 * e + 4])
                    } else {
                        [0; 4]
                    };
                    let upgrade_witness = witness && !old_cold.witnessed;
                    let upgrade_meta = witness == old_cold.witnessed
                        && if HAS_LIMITS {
                            (cand_flags, cand_limits) < (old_cold.flags, old_cold.limits)
                        } else {
                            cand_flags < old_cold.flags
                        };
                    if upgrade_witness || upgrade_meta {
                        let gen = old_cold.gen.wrapping_add(1);
                        old_cold.witnessed = witness;
                        old_cold.flags = cand_flags;
                        old_cold.limits = cand_limits;
                        old_cold.gen = gen;
                        // Re-push so witness/metadata updates propagate across zero-weight edges.
                        scratch.heap.push(HeapItem {
                            dist: next,
                            node: target,
                            gen,
                        });
                    }
                }
            }
        }

        for &dst in self.boundary {
            if src == dst {
                continue;
            }
            let du = dst as usize;
            let h = scratch.hot[du];
            if h.stamp == 0 {
                continue;
            }
            let c = scratch.cold[du];
            if c.witnessed {
                continue;
            }
            let dist_u32 = u32::try_from(h.dist)
                .map_err(|_| err("Shortcut distance exceeds u32::MAX"))?;
            out.extend_from_slice(&[
                src,
                dst,
                dist_u32,
                c.limits[0],
                c.limits[1],
                c.limits[2],
                c.limits[3],
                c.flags as u32,
            ]);
        }
        Ok(())
    }

    fn run<Q: Queue, const HAS_LIMITS: bool>(&self) -> Result<Vec<u32>> {
        let n = self.is_boundary.len();
        if self.boundary.len() >= 8 && n >= 64 {
            let per_source: Vec<Result<Vec<u32>>> = self
                .boundary
                .par_iter()
                .map_init(
                    || Scratch::<Q>::new(n),
                    |scratch, &src| {
                        let mut local = Vec::new();
                        self.run_source::<Q, HAS_LIMITS>(src, scratch, &mut local)?;
                        Ok(local)
                    },
                )
                .collect();
            let mut out = Vec::new();
            for chunk in per_source {
                out.extend_from_slice(&chunk?);
            }
            Ok(out)
        } else {
            let mut scratch = Scratch::<Q>::new(n);
            let mut out = Vec::new();
            for &src in self.boundary {
                self.run_source::<Q, HAS_LIMITS>(src, &mut scratch, &mut out)?;
            }
            Ok(out)
        }
    }

    fn execute(&self) -> Result<Vec<u32>> {
        match (self.radix, self.limits.is_empty()) {
            (false, true) => self.run::<MinHeap, false>(),
            (false, false) => self.run::<MinHeap, true>(),
            (true, true) => self.run::<Radix, false>(),
            (true, false) => self.run::<Radix, true>(),
        }
    }
}

pub fn compute_shortcuts(
    rows: &[u32],
    targets: &[u32],
    weights: &[u32],
    boundary: &[u32],
    flags: &[u8],
    limits: &[u32],
    radix: bool,
) -> Result<Vec<u32>> {
    validate_cell(rows, targets, weights, boundary, flags, limits, radix)?.execute()
}

#[napi]
pub fn shortcuts(
    rows: &[u32],
    targets: &[u32],
    weights: &[u32],
    boundary: &[u32],
    flags: &[u8],
    limits: &[u32],
    radix: bool,
) -> Result<Uint32Array> {
    Ok(compute_shortcuts(rows, targets, weights, boundary, flags, limits, radix)?.into())
}

#[napi(object)]
pub struct CellInput {
    pub rows: Uint32Array,
    pub targets: Uint32Array,
    pub weights: Uint32Array,
    pub boundary: Uint32Array,
    pub flags: Uint8Array,
    pub limits: Uint32Array,
    pub radix: bool,
}

#[napi]
pub fn shortcuts_batch(cells: Vec<CellInput>) -> Result<Vec<Uint32Array>> {
    let validated: Vec<Cell<'_>> = cells
        .iter()
        .map(|c| {
            validate_cell(
                c.rows.as_ref(),
                c.targets.as_ref(),
                c.weights.as_ref(),
                c.boundary.as_ref(),
                c.flags.as_ref(),
                c.limits.as_ref(),
                c.radix,
            )
        })
        .collect::<Result<Vec<_>>>()?;

    let results: Vec<Result<Vec<u32>>> = if validated.len() >= 2 {
        validated.par_iter().map(Cell::execute).collect()
    } else {
        validated.iter().map(Cell::execute).collect()
    };

    results
        .into_iter()
        .map(|r| r.map(Uint32Array::from))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_shortcuts(flat: &[u32]) -> Vec<[u32; 8]> {
        assert_eq!(flat.len() % 8, 0);
        flat.chunks_exact(8)
            .map(|c| c.try_into().unwrap())
            .collect()
    }

    #[test]
    fn overflow_guard_rejects_shortcut_exceeding_u32_max() {
        // 0 -> 1 -> 2, interior node 1, each edge weight u32::MAX -> dist = 2 * u32::MAX
        let rows = [0, 1, 2, 2];
        let targets = [1, 2];
        let weights = [u32::MAX, u32::MAX];
        let boundary = [0, 2];
        let flags = [0, 0];
        let err = compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &[], false)
            .unwrap_err();
        assert!(err.reason.contains("u32::MAX"));
        let err_radix =
            compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &[], true).unwrap_err();
        assert!(err_radix.reason.contains("u32::MAX"));
    }

    #[test]
    fn witnessed_path_above_u32_max_does_not_spuriously_error() {
        // 0 -> 1 -> 2 where 1 is also boundary; shortcuts 0->1 and 1->2 fit in u32::MAX.
        let rows = [0, 1, 2, 2];
        let targets = [1, 2];
        let weights = [u32::MAX, u32::MAX];
        let boundary = [0, 1, 2];
        let flags = [0, 0];
        let got = parse_shortcuts(
            &compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &[], true).unwrap(),
        );
        assert_eq!(
            got,
            vec![
                [0, 1, u32::MAX, 0, 0, 0, 0, 0],
                [1, 2, u32::MAX, 0, 0, 0, 0, 0],
            ]
        );
    }

    #[test]
    fn duplicate_boundary_vertices_rejected() {
        let rows = [0, 1, 1];
        let targets = [1];
        let weights = [5];
        let flags = [0];
        let err = compute_shortcuts(&rows, &targets, &weights, &[0, 1, 0], &flags, &[], false)
            .unwrap_err();
        assert!(err.reason.contains("Duplicate boundary"));
    }

    #[test]
    fn equal_cost_witness_propagates_across_zero_weight_edges() {
        // Boundary: 0, 1, 3. Interior: 2.
        // Path A (unwitnessed): 0 -> 2 (w=5) -> 3 (w=0), total=5
        // Path B (witnessed via boundary 1): 0 -> 1 (w=5) -> 2 (w=0) -> 3 (w=0), total=5
        // Reverse edge ordering as well to verify order independence.
        let rows_ab = [0, 2, 3, 4, 4];
        let targets_ab = [2, 1, 2, 3];
        let weights_ab = [5, 5, 0, 0];
        let flags_ab = [0, 0, 0, 0];
        let got_ab = parse_shortcuts(
            &compute_shortcuts(
                &rows_ab,
                &targets_ab,
                &weights_ab,
                &[0, 1, 3],
                &flags_ab,
                &[],
                false,
            )
            .unwrap(),
        );

        let rows_ba = [0, 2, 3, 4, 4];
        let targets_ba = [1, 2, 2, 3];
        let weights_ba = [5, 5, 0, 0];
        let got_ba = parse_shortcuts(
            &compute_shortcuts(
                &rows_ba,
                &targets_ba,
                &weights_ba,
                &[0, 1, 3],
                &flags_ab,
                &[],
                true,
            )
            .unwrap(),
        );
        // 0 -> 3 must be witnessed in both orders (only 0->1 and 1->3 emitted).
        assert_eq!(got_ab, got_ba);
        assert_eq!(
            got_ab,
            vec![[0, 1, 5, 0, 0, 0, 0, 0], [1, 3, 0, 0, 0, 0, 0, 0]]
        );
    }

    #[test]
    fn equal_cost_tie_break_on_flags_and_limits_is_deterministic() {
        // Two equal-cost interior paths 0 -> 1 -> 3 and 0 -> 2 -> 3 (cost 10).
        // Path 1: flags=2, limits=[10, 0, 0, 0]
        // Path 2: flags=1, limits=[20, 0, 0, 0]
        // Deterministic tie-break picks smaller (flags, limits) => flags=1, limits=[20,0,0,0].
        let rows = [0, 2, 3, 4, 4];
        let targets1 = [1, 2, 3, 3];
        let weights = [5, 5, 5, 5];
        let flags1 = [2, 1, 0, 0];
        let limits1 = [
            10, 0, 0, 0, // edge 0->1
            20, 0, 0, 0, // edge 0->2
            0, 0, 0, 0, // 1->3
            0, 0, 0, 0, // 2->3
        ];
        let got1 = parse_shortcuts(
            &compute_shortcuts(&rows, &targets1, &weights, &[0, 3], &flags1, &limits1, false)
                .unwrap(),
        );

        let targets2 = [2, 1, 3, 3];
        let flags2 = [1, 2, 0, 0];
        let limits2 = [
            20, 0, 0, 0, // edge 0->2
            10, 0, 0, 0, // edge 0->1
            0, 0, 0, 0, // 1->3
            0, 0, 0, 0, // 2->3
        ];
        let got2 = parse_shortcuts(
            &compute_shortcuts(&rows, &targets2, &weights, &[0, 3], &flags2, &limits2, true)
                .unwrap(),
        );
        assert_eq!(got1, vec![[0, 3, 10, 20, 0, 0, 0, 1]]);
        assert_eq!(got1, got2);
    }

    #[test]
    fn parallel_grid_cell_matches_minheap_and_radix() {
        // 10x10 directed grid (100 nodes >= 64, 16 boundary nodes >= 8) exercises rayon path.
        let side = 10usize;
        let n = side * side;
        let mut adj: Vec<Vec<(u32, u32, u8, [u32; 4])>> = vec![Vec::new(); n];
        for r in 0..side {
            for c in 0..side {
                let u = r * side + c;
                if c + 1 < side {
                    let v = (r * side + c + 1) as u32;
                    adj[u].push((v, 10 + ((r + c) % 3) as u32, ((r + c) & 1) as u8, [300, 0, 0, 0]));
                }
                if r + 1 < side {
                    let v = ((r + 1) * side + c) as u32;
                    adj[u].push((v, 10 + ((r * 2 + c) % 3) as u32, 0, [250, 0, 0, 0]));
                }
                if c > 0 {
                    let v = (r * side + c - 1) as u32;
                    adj[u].push((v, 15, 0, [0, 0, 0, 0]));
                }
            }
        }
        let mut rows = Vec::with_capacity(n + 1);
        rows.push(0u32);
        let mut targets = Vec::new();
        let mut weights = Vec::new();
        let mut flags = Vec::new();
        let mut limits = Vec::new();
        for edges in &adj {
            for &(v, w, f, lim) in edges {
                targets.push(v);
                weights.push(w);
                flags.push(f);
                limits.extend_from_slice(&lim);
            }
            rows.push(targets.len() as u32);
        }
        let mut boundary = Vec::new();
        for r in 0..side {
            boundary.push((r * side) as u32);
            if r < 6 {
                boundary.push((r * side + side - 1) as u32);
            }
        }
        let min_res =
            compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &limits, false)
                .unwrap();
        let radix_res =
            compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &limits, true).unwrap();
        assert_eq!(min_res, radix_res);
        assert!(!min_res.is_empty());
        // No limits specialization must match as well.
        let min_nolim =
            compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &[], false).unwrap();
        let radix_nolim =
            compute_shortcuts(&rows, &targets, &weights, &boundary, &flags, &[], true).unwrap();
        assert_eq!(min_nolim, radix_nolim);
    }
}
