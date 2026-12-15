//! Merge nearby members within each pack. Use bounded concurrent reads
//! for the endpoint wave and geometry after shortcut expansion.
use super::*;

struct Range {
    shard: usize,
    pack: usize,
    start: u64,
    end: u64,
    refs: Vec<Ptr>,
}

impl Graph {
    pub(super) fn prefetch_cells(
        &self,
        leaves: impl Iterator<Item = usize>,
        including_cells: bool,
    ) -> Result<()> {
        let mut pending = Vec::new();
        {
            let cache = self.cache.borrow();
            for id in leaves {
                let leaf = &self.root.leaves[id];
                if including_cells && !cache.cells.contains_key(&id) {
                    pending.push(leaf.cell);
                }
                if !cache.geometry.contains_key(&id) {
                    pending.push(leaf.geom);
                }
            }
        }
        self.prefetch(pending)
    }

    pub(super) fn prefetch(&self, mut ptrs: Vec<Ptr>) -> Result<()> {
        // For local indexes seek directly to each compressed member.
        if !self.remote || ptrs.is_empty() {
            return Ok(());
        }
        ptrs.sort_unstable_by_key(|p| (p.shard, p.pack, p.offset));
        ptrs.dedup_by_key(|p| p.hash);
        let mut ranges: Vec<Range> = Vec::new();
        let mut total = 0u64;
        for p in ptrs {
            total += u64::from(p.length);
            if total > 16 << 20 {
                break;
            }
            let end = p.offset + u64::from(p.length);
            if let Some(last) = ranges.last_mut() {
                if last.shard == p.shard
                    && last.pack == p.pack
                    && p.offset >= last.end
                    && p.offset - last.end <= 48 * 1024
                    && end - last.start <= 2 << 20
                {
                    last.end = end;
                    last.refs.push(p);
                    continue;
                }
            }
            ranges.push(Range {
                shard: p.shard,
                pack: p.pack,
                start: p.offset,
                end,
                refs: vec![p],
            });
        }
        let source = &self.source;
        for batch in ranges.chunks(6) {
            std::thread::scope(|scope| -> Result<()> {
                let mut jobs = Vec::new();
                for range in batch {
                    let name = self.root.path(&range.refs[0])?;
                    let span = (range.start, range.end - range.start);
                    let handle = std::thread::Builder::new()
                        .spawn_scoped(scope, move || source.read(name, Some(span)))
                        .map_err(|e| e.to_string())?;
                    jobs.push((range, handle));
                }
                for (range, handle) in jobs {
                    let bytes = handle.join().map_err(|_| "Route range worker failed")??;
                    let mut cache = self.cache.borrow_mut();
                    cache.requests += 1;
                    cache.bytes += bytes.len();
                    for p in &range.refs {
                        let start = (p.offset - range.start) as usize;
                        cache
                            .pending
                            .insert(p.hash, bytes[start..start + p.length as usize].to_vec());
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}
