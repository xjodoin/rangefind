//! Read the logical-to-physical permutation and its pointer records together.
//! The window ends at the OSM/civic boundary even if partially filled.
use super::{DocPagePointerMeta, IndexEngine, PageLayout};
use crate::codec::doc_pages;
use crate::error::{Error, Result};
use crate::pointer::Pointer;
use crate::rt::Promise;
use crate::util::bytes::Bytes;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const WINDOW: usize = 96;
const EXTRA: usize = WINDOW + 8;

fn invalid() -> Error {
    Error::new("Invalid Rangefind spatial page window.")
}

fn verify(first: usize, rows: usize, frame: &[u8]) -> Result<()> {
    if frame.len() < EXTRA || rows > WINDOW {
        return Err(invalid());
    }
    let (bytes, tag) = frame.split_at(frame.len() - 8);
    let digest = Sha256::new()
        .chain_update((first as u64).to_le_bytes())
        .chain_update(bytes)
        .finalize();
    if &digest[..8] != tag {
        return Err(invalid());
    }
    let mut seen = [false; WINDOW];
    for &rank in &bytes[..rows] {
        if rank as usize >= rows || std::mem::replace(&mut seen[rank as usize], true) {
            return Err(invalid());
        }
    }
    Ok(())
}

impl IndexEngine {
    pub(super) async fn spatial_indexes(
        &self,
        indexes: &[i32],
        pages: &mut Value,
    ) -> Result<Option<Vec<i32>>> {
        let spatial = pages["pointers"]["order"] == "hilbert-96-v2";
        let Some(encoding) = pages["encoding"]
            .as_str()
            .and_then(|s| s.strip_prefix("spatial-v2+"))
        else {
            return if spatial { Err(invalid()) } else { Ok(None) };
        };
        if !spatial {
            return Err(invalid());
        }
        pages["encoding"] = Value::from(encoding);
        let layout = PageLayout::parse(pages)?;
        let rows = pages["spatial_rows"]
            .as_u64()
            .filter(|&n| n <= i32::MAX as u64)
            .ok_or_else(invalid)? as usize;
        let meta = DocPagePointerMeta::from_json(&pages["pointers"]);
        let file = meta.file.as_ref().ok_or_else(invalid)?;
        let widths = [
            meta.widths.pack,
            meta.widths.offset,
            meta.widths.length,
            meta.widths.logical_length,
        ];
        if meta.version != 2
            || meta.format != "rfhilbertptr-v2"
            || meta.data_offset > 128
            || widths.iter().any(|n| !(1..=4).contains(n))
            || meta.record_bytes != widths.iter().sum::<usize>() + 32
            || meta.checksum_bytes != 32
        {
            return Err(invalid());
        }
        let mut block = 0;
        let mut segments = Vec::new();
        for (i, s) in layout.0.iter().enumerate() {
            let end = layout.0.get(i + 1).map_or(rows, |next| next.start);
            if !matches!(s.size, 8 | 16 | 24 | 32)
                || end > rows
                || s.start > end
                || s.page_start > rows
                || s.page_start + (end - s.start).div_ceil(s.size) > meta.count
            {
                return Err(invalid());
            }
            segments.push((block, end));
            block += (end - s.start).div_ceil(WINDOW);
        }
        let mut items = Vec::new();
        let mut slots = Vec::with_capacity(indexes.len());
        let mut specs = HashMap::new();
        for &id in indexes {
            let id = id as usize;
            if id >= rows {
                return Err(invalid());
            }
            let i = layout.0.partition_point(|s| s.start <= id) - 1;
            let s = &layout.0[i];
            let (offset, end) = segments[i];
            let index = (id - s.start) / WINDOW;
            let first = s.start + index * WINDOW;
            let count = WINDOW.min(end - first);
            let bytes = EXTRA + count.div_ceil(s.size) * meta.record_bytes;
            let pos = meta.data_offset as u64
                + layout.page(first) as u64 * meta.record_bytes as u64
                + (offset + index) as u64 * EXTRA as u64;
            if specs.insert(first, (count, bytes)).is_none() {
                items.push((first, Pointer::new(file, pos, bytes as u64)));
            }
            slots.push((first, id - first));
        }
        let loaded = self
            .load_batch_observed(
                &self.spatial_windows,
                items,
                &self.options.range_plans.doc_page_pointers,
                |p| self.url(p),
                |first, _, bytes| {
                    let (count, n) = specs[first];
                    if bytes.len() != n {
                        return Err(invalid());
                    }
                    verify(*first, count, &bytes)?;
                    Ok(Bytes::new(bytes.to_vec()))
                },
            )
            .await;
        let (_, windows) =
            loaded.inspect_err(|_| self.io.merged_ranges.invalidate(&self.url(file)))?;
        let mut data = HashMap::new();
        for (first, promise) in windows {
            data.insert(first, promise.await?);
        }
        let mut mapped = Vec::with_capacity(indexes.len());
        for (first, slot) in slots {
            let frame = &data[&first];
            let rank = first + usize::from(frame[slot]);
            let page = layout.page(rank);
            if !self.doc_page_cache.has(&page) && !self.doc_page_pointer_cache.has(&page) {
                let offset = WINDOW + (page - layout.page(first)) * meta.record_bytes;
                let pointer = doc_pages::decode_doc_page_pointer_record(
                    frame,
                    offset,
                    &meta,
                    &meta.pack_table,
                )?;
                self.doc_page_pointer_cache
                    .set(page, Promise::resolved(pointer));
            }
            mapped.push(rank as i32);
        }
        Ok(Some(mapped))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_reordered_and_truncated_windows() {
        let mut frame = vec![0; WINDOW + 41];
        frame[..3].copy_from_slice(&[2, 0, 1]);
        let tag = Sha256::new()
            .chain_update(96u64.to_le_bytes())
            .chain_update(&frame)
            .finalize();
        frame.extend_from_slice(&tag[..8]);
        assert!(verify(96, 3, &frame).is_ok());
        assert!(verify(0, 3, &frame).is_err());
        assert!(verify(96, 4, &frame).is_err());
        assert!(verify(96, 2, &frame).is_err());
        frame.pop();
        assert!(verify(96, 3, &frame).is_err());
    }
}
