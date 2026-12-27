//! Object pointers (`rfbp-v1` / v2 with inline raw 8-byte `xxh3_64` checksums)
//! and the range-merge planner (`group_ranges`).

use std::rc::Rc;

use rustc_hash::FxHashMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checksum {
    pub algorithm: Rc<str>,
    pub value: Rc<str>,
}

impl Checksum {
    pub fn sha256(value: impl AsRef<str>) -> Self {
        Checksum { algorithm: Rc::from("sha256"), value: Rc::from(value.as_ref()) }
    }

    pub fn xxh3(hash: u64) -> Self {
        Checksum { algorithm: Rc::from("xxh3-64"), value: Rc::from(format!("{hash:016x}")) }
    }
}

/// A byte span inside a pack file, optionally checksummed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pointer {
    pub pack: Rc<str>,
    pub offset: u64,
    pub length: u64,
    pub logical_length: Option<u64>,
    pub checksum: Option<Checksum>,
    /// Row in the doc-values checksum sidecar (`rfdvm-v1`), when the
    /// checksum is stored out of line.
    pub checksum_row: Option<u64>,
}

impl Pointer {
    pub fn new(pack: impl AsRef<str>, offset: u64, length: u64) -> Self {
        Pointer { pack: Rc::from(pack.as_ref()), offset, length, ..Default::default() }
    }

    /// Attach an inline XXH3-64 checksum (decoded from raw 8-byte wire format
    /// in Rangefind 2.0 manifests/headers, keeping `Pointer` ABI-compatible).
    pub fn with_xxh3(mut self, hash: u64) -> Self {
        self.checksum = Some(Checksum::xxh3(hash));
        self
    }

    pub fn xxh3_64(&self) -> Option<u64> {
        let cs = self.checksum.as_ref()?;
        if cs.algorithm.as_ref() == "xxh3-64" {
            u64::from_str_radix(&cs.value, 16).ok()
        } else {
            None
        }
    }

    pub fn has_checksum(&self) -> bool {
        self.checksum.as_ref().is_some_and(|c| !c.value.is_empty())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RangePlan {
    pub merge_gap_bytes: f64,
    pub max_merged_bytes: f64,
    pub max_overfetch_bytes: f64,
    pub max_overfetch_ratio: f64,
}

impl RangePlan {
    pub const fn new(merge_gap_bytes: f64, max_overfetch_bytes: f64, max_overfetch_ratio: f64) -> Self {
        RangePlan { merge_gap_bytes, max_merged_bytes: f64::INFINITY, max_overfetch_bytes, max_overfetch_ratio }
    }

    pub const fn with_max_merged(mut self, max_merged_bytes: f64) -> Self {
        self.max_merged_bytes = max_merged_bytes;
        self
    }
}

pub struct RangeGroup<T> {
    pub pack: Rc<str>,
    pub start: u64,
    pub end: u64,
    pub items: Vec<(Pointer, T)>,
}

/// Merge nearby byte ranges of the same pack into single requests when the
/// extra transfer stays inside the plan's overfetch bounds. Packs keep
/// first-seen order and items sort by offset. O(N log N) via FxHashMap.
pub fn group_ranges<T>(items: Vec<(Pointer, T)>, plan: &RangePlan) -> Vec<RangeGroup<T>> {
    let mut packs: Vec<(Rc<str>, Vec<(Pointer, T)>)> = Vec::new();
    let mut pack_index: FxHashMap<Rc<str>, usize> = FxHashMap::default();
    for item in items {
        if let Some(&idx) = pack_index.get(&item.0.pack) {
            packs[idx].1.push(item);
        } else {
            let idx = packs.len();
            pack_index.insert(item.0.pack.clone(), idx);
            packs.push((item.0.pack.clone(), vec![item]));
        }
    }
    let mut groups: Vec<RangeGroup<T>> = Vec::new();
    for (pack, mut list) in packs {
        list.sort_by_key(|(pointer, _)| pointer.offset);
        let mut exact_bytes = 0f64;
        let mut open = false;
        for item in list {
            let start = item.0.offset;
            let end = item.0.offset + item.0.length;
            let item_bytes = (end - start) as f64;
            if open {
                let current = groups.last_mut().expect("open group");
                let next_end = current.end.max(end);
                let merged = (next_end - current.start) as f64;
                let exact = exact_bytes + item_bytes;
                let overfetch = merged - exact;
                let should_merge = (start as f64) <= current.end as f64 + plan.merge_gap_bytes
                    && merged <= plan.max_merged_bytes
                    && overfetch <= plan.max_overfetch_bytes
                    && merged <= exact * plan.max_overfetch_ratio;
                if should_merge {
                    current.items.push(item);
                    current.end = next_end;
                    exact_bytes = exact;
                    continue;
                }
            }
            groups.push(RangeGroup { pack: pack.clone(), start, end, items: vec![item] });
            exact_bytes = item_bytes;
            open = true;
        }
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_within_bounds() {
        let plan = RangePlan::new(8.0, 64.0, 4.0);
        let items = vec![
            (Pointer::new("b", 0, 10), 0),
            (Pointer::new("a", 100, 10), 1),
            (Pointer::new("a", 0, 10), 2),
            (Pointer::new("a", 14, 10), 3),
        ];
        let groups = group_ranges(items, &plan);
        assert_eq!(groups.len(), 3);
        assert_eq!(&*groups[0].pack, "b");
        assert_eq!((groups[1].start, groups[1].end), (0, 24));
        assert_eq!(groups[1].items.iter().map(|item| item.1).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!((groups[2].start, groups[2].end), (100, 110));
    }
}
