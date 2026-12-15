//! Reuse bytes between items of successful immutable pack reads. Byte
//! windows never bypass the consuming lane's checksums or decoders.
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::{Rc, Weak};

use crate::budget::{CacheBudget, CacheCost, ENTRY_OVERHEAD_BYTES};
use crate::rt::{Promise, PromiseCache};
use crate::pointer::RangeGroup;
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

// The global engine budget may drop any window between calls. Only the
// budgeted cache owns the bytes and URL. The small weak index also enforces
// a hard per-engine limit during a call and with the global budget disabled.
pub(super) struct RangeCache {
    limit: usize,
    next: Cell<u64>,
    values: PromiseCache<u64, Rc<Window>>,
    index: RefCell<VecDeque<Weak<Window>>>,
}

fn immutable(url: &str) -> bool {
    let name = url.split(['?', '#']).next().unwrap_or_default().rsplit('/').next().unwrap_or_default();
    let stem = name.strip_suffix(".gz").unwrap_or(name);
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
            index: RefCell::new(VecDeque::new()),
        }
    }

    pub(super) fn find(&self, url: &str, start: u64, end: u64) -> Option<Bytes> {
        let mut index = self.index.borrow_mut();
        let pos = index.iter().rposition(|item| {
            item.upgrade().is_some_and(|w| w.start <= start && w.end >= end && w.url == url)
        })?;
        let weak = index.remove(pos)?;
        let window = weak.upgrade()?;
        // Touch the shared budget as well as the local LRU.
        if !self.values.has(&window.id) {
            return None;
        }
        index.push_back(weak);
        Some(window.data.slice((start - window.start) as usize, (end - window.start) as usize))
    }

    // Trim already-covered items at both ends of a merged group without
    // ever splitting the outstanding network read into additional requests.
    pub(super) fn partition<T>(&self, url: &str, group: RangeGroup<T>, out: &mut Vec<(RangeGroup<T>, Option<Bytes>)>) {
        let hit = self.find(url, group.start, group.end);
        if hit.is_some() || group.items.len() < 2 || !self.index.borrow().iter().any(|weak| {
            weak.upgrade().is_some_and(|w| w.start < group.end && w.end > group.start && w.url == url)
        }) {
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
        self.index.borrow_mut().retain(|item| {
            let Some(window) = item.upgrade() else { return false };
            if window.url == url {
                self.values.delete(&window.id);
                return false;
            }
            true
        });
    }

    pub(super) fn store(&self, url: &str, start: u64, end: u64, data: Bytes) {
        if self.limit == 0 || data.len() as u64 != end - start || data.len() > self.limit || !immutable(url) {
            return;
        }
        // Some transports return a view of a much larger file. Do not
        // retain that backing allocation for a small gap.
        let data = if data.backing_len() > 2 * data.len() { Bytes::new(data.to_vec()) } else { data };
        let id = self.next.get();
        let window = Rc::new(Window { id, url: url.to_owned(), start, end, data });
        let mut cost = ENTRY_OVERHEAD_BYTES + window.cache_cost();
        if cost > self.limit {
            return;
        }
        let mut index = self.index.borrow_mut();
        let mut covered = false;
        index.retain(|item| {
            let Some(old) = item.upgrade() else { return false };
            if old.url == url {
                if old.start <= start && old.end >= end {
                    covered = true;
                } else if old.start >= start && old.end <= end {
                    self.values.delete(&old.id);
                    return false;
                }
            }
            cost += ENTRY_OVERHEAD_BYTES + old.cache_cost();
            true
        });
        if covered {
            return;
        }
        while cost > self.limit || index.len() >= MAX_WINDOWS {
            let Some(old) = index.pop_front().and_then(|item| item.upgrade()) else { break };
            cost -= ENTRY_OVERHEAD_BYTES + old.cache_cost();
            self.values.delete(&old.id);
        }
        index.push_back(Rc::downgrade(&window));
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
