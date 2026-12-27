//! Async HTTP/2 range prefetching for route graphs. Merge nearby members
//! within each pack and run multiplexed reads on the shared Tokio runtime
//! with cancellation support and zero per-batch OS thread spawns.
use super::*;
use crate::io::{self, CancelToken, CANCELLED_ERR};
use futures::stream::{self, StreamExt};

const PREFETCH_CONCURRENCY: usize = 6;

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
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        self.prefetch_cells_ext(leaves, including_cells, true, cancel)
    }

    pub(super) fn prefetch_cells_ext(
        &self,
        leaves: impl Iterator<Item = usize>,
        including_cells: bool,
        including_geom: bool,
        cancel: Option<&CancelToken>,
    ) -> Result<()> {
        let mut pending = Vec::new();
        {
            let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            for id in leaves {
                let Some(leaf) = self.root.leaves.get(id) else {
                    continue;
                };
                if including_cells && !cache.cells.contains_key(&id) {
                    pending.push(leaf.cell);
                }
                if including_geom && !cache.geometry.contains_key(&id) {
                    pending.push(leaf.geom);
                }
            }
        }
        self.prefetch(pending, cancel)
    }

    pub(super) fn prefetch(&self, mut ptrs: Vec<Ptr>, cancel: Option<&CancelToken>) -> Result<()> {
        // For local indexes seek directly to each compressed member via cached fds.
        if !self.remote || ptrs.is_empty() {
            return Ok(());
        }
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(CANCELLED_ERR.into());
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
        let root = &self.root;
        let results: Vec<Result<(Range, Vec<u8>)>> = io::block_on(async {
            let mut prepared = Vec::with_capacity(ranges.len());
            for range in ranges {
                let name = root.path(&range.refs[0])?;
                let span = (range.start, range.end - range.start);
                prepared.push((range, name, span));
            }
            Ok::<_, String>(
                stream::iter(prepared)
                    .map(|(range, name, span)| async move {
                        let bytes = source.read_immutable_async(name, Some(span), cancel).await?;
                        Ok((range, bytes))
                    })
                    .buffer_unordered(PREFETCH_CONCURRENCY)
                    .collect()
                    .await,
            )
        })?;
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let mut first_err = None;
        for item in results {
            match item {
                Ok((range, bytes)) => {
                    cache.requests += 1;
                    cache.bytes += bytes.len();
                    for p in &range.refs {
                        let start = (p.offset - range.start) as usize;
                        if let Some(slice) = bytes.get(start..start + p.length as usize) {
                            cache.pending.insert(p.hash, slice.to_vec());
                        }
                    }
                }
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }
}
