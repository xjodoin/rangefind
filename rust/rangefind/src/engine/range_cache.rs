//! O(1) hash-indexed LRU byte-window cache for immutable pack reads.
use std::cell::{Cell, RefCell};
use std::rc::{Rc, Weak};

use rustc_hash::FxHashMap;

use crate::budget::{CacheBudget, CacheCost, ENTRY_OVERHEAD_BYTES};
use crate::pointer::RangeGroup;
use crate::rt::{Promise, PromiseCache};
use crate::util::bytes::Bytes;

pub(super) const DEFAULT_BYTES: usize = 2 << 20;
const MAX_WINDOWS: usize = 256;

struct Window {
    id: u64,
    url: String,
    start: u64,
    end: u64,
    data: Bytes,
}

impl CacheCost for Window {
    fn cache_cost(&self) -> usize {
        128 + self.url.capacity() + self.data.cache_cost()
    }
}

struct LruNode {
    prev: usize,
    next: usize,
    weak: Weak<Window>,
    url: String,
}

const NONE: usize = usize::MAX;

/// O(1) doubly-linked arena LRU indexed by URL (`FxHashMap<String, Vec<usize>>`)
/// so lookups/promotions/evictions never linearly scan all 256 windows.
struct LruIndex {
    nodes: Vec<Option<LruNode>>,
    free: Vec<usize>,
    by_url: FxHashMap<String, Vec<usize>>,
    head: usize,
    tail: usize,
    len: usize,
}

impl Default for LruIndex {
    fn default() -> Self {
        Self { nodes: Vec::new(), free: Vec::new(), by_url: FxHashMap::default(), head: NONE, tail: NONE, len: 0 }
    }
}

impl LruIndex {
    fn link_tail(&mut self, idx: usize) {
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = self.tail;
            node.next = NONE;
        }
        if self.tail != NONE {
            if let Some(tail) = self.nodes[self.tail].as_mut() {
                tail.next = idx;
            }
        } else {
            self.head = idx;
        }
        self.tail = idx;
    }

    fn unlink(&mut self, idx: usize) {
        let (prev, next) = match self.nodes[idx].as_ref() {
            Some(n) => (n.prev, n.next),
            None => return,
        };
        if prev != NONE {
            if let Some(p) = self.nodes[prev].as_mut() { p.next = next; }
        } else {
            self.head = next;
        }
        if next != NONE {
            if let Some(n) = self.nodes[next].as_mut() { n.prev = prev; }
        } else {
            self.tail = prev;
        }
        if let Some(n) = self.nodes[idx].as_mut() {
            n.prev = NONE;
            n.next = NONE;
        }
    }

    fn touch(&mut self, idx: usize) {
        if self.tail == idx {
            return;
        }
        self.unlink(idx);
        self.link_tail(idx);
    }

    fn push(&mut self, url: String, weak: Weak<Window>) {
        let idx = if let Some(slot) = self.free.pop() {
            self.nodes[slot] = Some(LruNode { prev: NONE, next: NONE, weak, url: url.clone() });
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(LruNode { prev: NONE, next: NONE, weak, url: url.clone() }));
            slot
        };
        self.link_tail(idx);
        self.by_url.entry(url).or_default().push(idx);
        self.len += 1;
    }

    fn remove(&mut self, idx: usize) -> Option<Weak<Window>> {
        self.unlink(idx);
        let node = self.nodes[idx].take()?;
        if let Some(list) = self.by_url.get_mut(&node.url) {
            list.retain(|&i| i != idx);
            if list.is_empty() {
                self.by_url.remove(&node.url);
            }
        }
        self.free.push(idx);
        self.len = self.len.saturating_sub(1);
        Some(node.weak)
    }

    fn pop_head(&mut self) -> Option<Weak<Window>> {
        if self.head == NONE {
            return None;
        }
        self.remove(self.head)
    }
}

pub(super) struct RangeCache {
    limit: usize,
    next: Cell<u64>,
    values: PromiseCache<u64, Rc<Window>>,
    index: RefCell<LruIndex>,
}

fn immutable(url: &str) -> bool {
    let name = url.split(['?', '#']).next().unwrap_or_default().rsplit('/').next().unwrap_or_default();
    let stem = name.strip_suffix(".gz").or_else(|| name.strip_suffix(".zst")).unwrap_or(name);
    let stem = stem.strip_suffix(".bin").unwrap_or(stem);
    let Some((_, hash)) = stem.rsplit_once(['.', '-']) else { return false };
    stem.len() < name.len() && (16..=64).contains(&hash.len()) && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

impl RangeCache {
    pub(super) fn new(budget: &Rc<CacheBudget>, bytes: usize) -> Self {
        let limit = if budget.is_bounded() { bytes.min(budget.limit() / 8) } else { bytes };
        Self {
            limit,
            next: Cell::new(0),
            values: PromiseCache::budgeted(budget, "mergedRanges"),
            index: RefCell::new(LruIndex::default()),
        }
    }

    pub(super) fn find(&self, url: &str, start: u64, end: u64) -> Option<Bytes> {
        let mut index = self.index.borrow_mut();
        let candidates: Vec<usize> = index.by_url.get(url)?.iter().rev().copied().collect();
        for idx in candidates {
            let weak = index.nodes[idx].as_ref()?.weak.clone();
            let Some(window) = weak.upgrade() else {
                index.remove(idx);
                continue;
            };
            if window.start <= start && window.end >= end {
                if !self.values.has(&window.id) {
                    index.remove(idx);
                    return None;
                }
                index.touch(idx);
                return Some(window.data.slice((start - window.start) as usize, (end - window.start) as usize));
            }
        }
        None
    }

    pub(super) fn partition<T>(&self, url: &str, group: RangeGroup<T>, out: &mut Vec<(RangeGroup<T>, Option<Bytes>)>) {
        let hit = self.find(url, group.start, group.end);
        let has_overlap = hit.is_none() && group.items.len() >= 2 && {
            let index = self.index.borrow();
            index.by_url.get(url).is_some_and(|list| {
                list.iter().any(|&idx| {
                    index.nodes[idx]
                        .as_ref()
                        .and_then(|n| n.weak.upgrade())
                        .is_some_and(|w| w.start < group.end && w.end > group.start)
                })
            })
        };
        if hit.is_some() || !has_overlap {
            out.push((group, hit));
            return;
        }
        let mut pending = RangeGroup { pack: group.pack.clone(), start: u64::MAX, end: 0, items: Vec::new() };
        for item in group.items {
            let start = item.0.offset;
            let end = start + item.0.length;
            if let Some(hit) = self.find(url, start, end) {
                out.push((RangeGroup { pack: group.pack.clone(), start, end, items: vec![item] }, Some(hit)));
            } else {
                pending.start = pending.start.min(start);
                pending.end = pending.end.max(end);
                pending.items.push(item);
            }
        }
        if !pending.items.is_empty() {
            out.push((pending, None));
        }
    }

    pub(super) fn invalidate(&self, url: &str) {
        let mut index = self.index.borrow_mut();
        let Some(idxs) = index.by_url.remove(url) else { return };
        for idx in idxs {
            index.unlink(idx);
            if let Some(node) = index.nodes[idx].take() {
                if let Some(w) = node.weak.upgrade() {
                    self.values.delete(&w.id);
                }
            }
            index.free.push(idx);
            index.len = index.len.saturating_sub(1);
        }
    }

    pub(super) fn store(&self, url: &str, start: u64, end: u64, data: Bytes) {
        if self.limit == 0 || data.len() as u64 != end - start || data.len() > self.limit || !immutable(url) {
            return;
        }
        let data = if data.backing_len() > 2 * data.len() { Bytes::new(data.to_vec()) } else { data };
        let id = self.next.get();
        let window = Rc::new(Window { id, url: url.to_owned(), start, end, data });
        let mut cost = ENTRY_OVERHEAD_BYTES + window.cache_cost();
        if cost > self.limit {
            return;
        }
        let mut index = self.index.borrow_mut();
        // Prune dead nodes & check coverage for the same URL.
        let mut remove_list = Vec::new();
        if let Some(same_url) = index.by_url.get(url) {
            for &idx in same_url {
                let Some(old) = index.nodes[idx].as_ref().and_then(|n| n.weak.upgrade()) else {
                    remove_list.push(idx);
                    continue;
                };
                if old.start <= start && old.end >= end {
                    return;
                }
                if old.start >= start && old.end <= end {
                    self.values.delete(&old.id);
                    remove_list.push(idx);
                }
            }
        }
        for idx in remove_list {
            index.remove(idx);
        }
        // Compute current total cost from active nodes.
        let mut cur = index.head;
        while cur != NONE {
            let next = index.nodes[cur].as_ref().map(|n| n.next).unwrap_or(NONE);
            if let Some(old) = index.nodes[cur].as_ref().and_then(|n| n.weak.upgrade()) {
                cost += ENTRY_OVERHEAD_BYTES + old.cache_cost();
            } else {
                index.remove(cur);
            }
            cur = next;
        }
        while cost > self.limit || index.len >= MAX_WINDOWS {
            let Some(old) = index.pop_head().and_then(|w| w.upgrade()) else { break };
            cost -= ENTRY_OVERHEAD_BYTES + old.cache_cost();
            self.values.delete(&old.id);
        }
        index.push(url.to_owned(), Rc::downgrade(&window));
        self.values.set(id, Promise::resolved(window));
        self.next.set(id.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pointer::Pointer;

    const PACK: &str = "https://example.org/0000.0123456789abcdef.bin.gz";

    #[test]
    fn scope_lru_and_budget() {
        let budget = CacheBudget::new(64 * 1024);
        let cache = RangeCache::new(&budget, 3000);
        let other = format!("{PACK}?version=2");
        let bytes = Bytes::new(vec![5; 2048]);
        {
            let _scope = budget.enter();
            cache.store(PACK, 0, 2048, bytes.clone());
            assert_eq!(&cache.find(PACK, 5, 7).unwrap()[..], &[5; 2]);
            assert!(cache.find(PACK, 2047, 2049).is_none());
            assert!(cache.find(&other, 5, 7).is_none());
            cache.store(&other, 0, 2048, bytes.clone());
            assert!(cache.find(PACK, 5, 7).is_none());
            assert!(cache.find(&other, 5, 7).is_some());
        }
        assert!((2048..=3000).contains(&budget.used()));
        cache.invalidate(&other);
        assert_eq!(budget.used(), 0);
        for url in ["mutable.bin", "mutable.bin?name=file.0123456789abcdef.bin", "hash.0123456789abcdef.bin/file.bin"] {
            cache.store(url, 0, 2048, bytes.clone());
            assert!(cache.find(url, 0, 1).is_none());
        }
        let tiny = RangeCache::new(&CacheBudget::new(1), DEFAULT_BYTES);
        tiny.store(PACK, 0, 2048, bytes);
        assert!(tiny.find(PACK, 0, 1).is_none());
    }

    #[test]
    fn trim_cached_prefix_and_suffix_without_adding_requests() {
        let cache = RangeCache::new(&CacheBudget::unbounded(), DEFAULT_BYTES);
        cache.store(PACK, 0, 20, Bytes::new(vec![1; 20]));
        cache.store(PACK, 40, 60, Bytes::new(vec![2; 20]));
        let mut parts = Vec::new();
        let items = [10, 23, 33, 45].into_iter().map(|n| (Pointer::new(PACK, n, 2), ())).collect();
        cache.partition(PACK, RangeGroup { pack: PACK.into(), start: 10, end: 47, items }, &mut parts);
        assert_eq!(parts.len(), 3);
        let missing: Vec<_> = parts.iter().filter(|p| p.1.is_none()).map(|p| (p.0.start, p.0.end)).collect();
        assert_eq!(missing, [(23, 35)]);
    }
}
