//! Shortest-path shortcuts in one CSR cell. Preserve the JS heaps' exact
//! tie order: equally short paths can have different access restrictions.
use crate::err;
use napi::{bindgen_prelude::Uint32Array, Result};
use napi_derive::napi;

type Entry = (u64, u32);
trait Queue: Default {
    fn clear(&mut self);
    fn push(&mut self, item: Entry);
    fn pop(&mut self) -> Option<Entry>;
}
#[derive(Default)]
struct MinHeap(Vec<Entry>);
impl Queue for MinHeap {
    fn clear(&mut self) {
        self.0.clear()
    }
    fn push(&mut self, item: Entry) {
        let mut i = self.0.len();
        self.0.push(item);
        while i > 0 {
            let p = (i - 1) / 2;
            if self.0[p].0 <= item.0 {
                break;
            }
            self.0[i] = self.0[p];
            i = p;
        }
        self.0[i] = item;
    }
    fn pop(&mut self) -> Option<Entry> {
        let root = *self.0.first()?;
        let last = self.0.pop()?;
        if !self.0.is_empty() {
            let mut i = 0;
            while 2 * i + 1 < self.0.len() {
                let mut c = i * 2 + 1;
                if c + 1 < self.0.len() && self.0[c + 1].0 < self.0[c].0 {
                    c += 1
                }
                if self.0[c].0 >= last.0 {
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
    buckets: [Vec<Entry>; 65],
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
    fn clear(&mut self) {
        self.last = 0;
        for q in &mut self.buckets {
            q.clear()
        }
    }
    fn push(&mut self, x: Entry) {
        let i = 64 - (x.0 ^ self.last).leading_zeros() as usize;
        self.buckets[i].push(x);
    }
    fn pop(&mut self) -> Option<Entry> {
        if self.buckets[0].is_empty() {
            let k = self.buckets.iter().position(|b| !b.is_empty())?;
            let mut queue = std::mem::take(&mut self.buckets[k]);
            self.last = queue.iter().map(|x| x.0).min()?;
            for x in queue.drain(..) {
                self.push(x)
            }
            self.buckets[k] = queue;
        }
        self.buckets[0].pop()
    }
}
#[derive(Clone, Copy, Default)]
struct Path {
    dist: u64,
    limits: [u32; 4],
    flags: u8,
    witnessed: bool,
    stamp: u32,
}

struct Cell<'a> {
    rows: &'a [u32],
    targets: &'a [u32],
    weights: &'a [u32],
    boundary: &'a [u32],
    flags: &'a [u8],
    limits: &'a [u32],
}
impl Cell<'_> {
    fn run<Q: Queue>(&self) -> Vec<u32> {
        let mut heap = Q::default();
        let mut is_boundary = vec![false; self.rows.len() - 1];
        let mut paths = vec![Path::default(); is_boundary.len()];
        for &v in self.boundary {
            is_boundary[v as usize] = true;
        }
        let mut out = Vec::new();
        for (i, &src) in self.boundary.iter().enumerate() {
            let stamp = i as u32 + 1;
            paths[src as usize] = Path {
                stamp,
                ..Path::default()
            };
            heap.clear();
            heap.push((0, src));
            let mut left = self.boundary.len() - 1;
            while let Some((dist, v)) = heap.pop() {
                let u = v as usize;
                let p = paths[u];
                if dist != p.dist {
                    continue;
                }
                let through = v != src && is_boundary[u];
                if through {
                    left -= 1;
                    if left == 0 {
                        break;
                    }
                }
                let witness = p.witnessed || through;
                for e in self.rows[u] as usize..self.rows[u + 1] as usize {
                    let target = self.targets[e];
                    let next = dist + self.weights[e] as u64;
                    let old = &mut paths[target as usize];
                    if old.stamp != stamp || next < old.dist {
                        let mut limits = p.limits;
                        if !self.limits.is_empty() {
                            for (j, x) in limits.iter_mut().enumerate() {
                                let y = self.limits[4 * e + j];
                                if *x == 0 || (y != 0 && y < *x) {
                                    *x = y;
                                }
                            }
                        }
                        *old = Path {
                            stamp,
                            dist: next,
                            flags: p.flags | self.flags[e],
                            limits,
                            witnessed: witness,
                        };
                        heap.push((next, target));
                    } else if next == old.dist && witness {
                        old.witnessed = true;
                    }
                }
            }
            for &dst in self.boundary {
                let p = paths[dst as usize];
                if src != dst && p.stamp == stamp && !p.witnessed {
                    out.extend([src, dst, p.dist as u32]);
                    out.extend(p.limits);
                    out.push(p.flags as u32);
                }
            }
        }
        out
    }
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
    let n = rows.len().saturating_sub(1);
    let m = targets.len();
    if rows.first() != Some(&0)
        || rows.last().copied().map(|v| v as usize) != Some(m)
        || rows.windows(2).any(|a| a[0] > a[1])
        || m != weights.len()
        || m != flags.len()
        || (!limits.is_empty() && limits.len() != 4 * m)
        || boundary.len() < 2
        || targets.iter().chain(boundary).any(|&x| x as usize >= n)
    {
        return Err(err("Invalid route cell columns"));
    }
    let cell = Cell {
        rows,
        targets,
        weights,
        boundary,
        flags,
        limits,
    };
    Ok(if radix {
        cell.run::<Radix>()
    } else {
        cell.run::<MinHeap>()
    }
    .into())
}
