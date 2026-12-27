//! Filter bitmaps: `rffilterbitmap-v1` (dense), v2 (sparse decoded straight
//! into Roaring — zero 32 MiB dense expansion!), and **`rffilterbitmap-v3`**
//! (`roaring::RoaringBitmap` encoder & decoder).

use roaring::RoaringBitmap;

use super::binary::FILTER_BITMAP_MAGIC;
use super::postings::data_view_error;
use crate::error::{Error, Result};
use crate::util::bytes::Bytes;

pub const FILTER_BITMAP_FORMAT: &str = "rffilterbitmap-v1";
pub const FILTER_BITMAP_V3_FORMAT: &str = "rffilterbitmap-v3";

#[derive(Clone, Debug)]
pub enum FilterBitmapData {
    Dense(Bytes),
    Roaring(RoaringBitmap),
}

#[derive(Clone, Debug)]
pub struct FilterBitmap {
    pub total: u32,
    pub data: FilterBitmapData,
}

impl FilterBitmap {
    pub fn from_roaring(total: u32, bitmap: RoaringBitmap) -> Self {
        FilterBitmap { total, data: FilterBitmapData::Roaring(bitmap) }
    }

    pub fn from_dense(total: u32, bytes: Bytes) -> Self {
        FilterBitmap { total, data: FilterBitmapData::Dense(bytes) }
    }

    pub fn format(&self) -> &'static str {
        match &self.data {
            FilterBitmapData::Dense(_) => FILTER_BITMAP_FORMAT,
            FilterBitmapData::Roaring(_) => FILTER_BITMAP_V3_FORMAT,
        }
    }

    /// O(1) membership test across dense and Roaring representations.
    #[inline]
    pub fn has(&self, doc: i64) -> bool {
        if doc < 0 || doc >= self.total as i64 {
            return false;
        }
        match &self.data {
            FilterBitmapData::Dense(bytes) => {
                let byte = bytes.get((doc >> 3) as usize).copied().unwrap_or(0);
                byte & (1u8 << (doc & 7)) != 0
            }
            FilterBitmapData::Roaring(bitmap) => bitmap.contains(doc as u32),
        }
    }

    /// Borrow the underlying Roaring bitmap when stored as v2/v3.
    pub fn as_roaring(&self) -> Option<&RoaringBitmap> {
        match &self.data {
            FilterBitmapData::Roaring(bitmap) => Some(bitmap),
            FilterBitmapData::Dense(_) => None,
        }
    }

    /// Convert any bitmap to a `RoaringBitmap` (used by in-scan vector filtering
    /// and multi-clause Roaring intersections).
    pub fn to_roaring(&self) -> RoaringBitmap {
        match &self.data {
            FilterBitmapData::Roaring(bitmap) => bitmap.clone(),
            FilterBitmapData::Dense(bytes) => {
                let mut out = RoaringBitmap::new();
                let limit = self.total as usize;
                let mut byte_idx = 0usize;
                while byte_idx + 8 <= bytes.len() {
                    let mut word = u64::from_le_bytes(bytes[byte_idx..byte_idx + 8].try_into().unwrap());
                    let base = (byte_idx * 8) as u32;
                    while word != 0 {
                        let tz = word.trailing_zeros();
                        let doc = base + tz;
                        if (doc as usize) < limit {
                            out.insert(doc);
                        }
                        word &= word - 1;
                    }
                    byte_idx += 8;
                }
                while byte_idx < bytes.len() {
                    let mut b = bytes[byte_idx];
                    let base = (byte_idx * 8) as u32;
                    while b != 0 {
                        let tz = b.trailing_zeros();
                        let doc = base + tz;
                        if (doc as usize) < limit {
                            out.insert(doc);
                        }
                        b &= b - 1;
                    }
                    byte_idx += 1;
                }
                out
            }
        }
    }

    /// Approximate heap byte cost for cache budgeting.
    pub fn cache_bytes(&self) -> usize {
        match &self.data {
            FilterBitmapData::Dense(bytes) => bytes.backing_len(),
            FilterBitmapData::Roaring(bitmap) => bitmap.serialized_size(),
        }
    }
}

/// `filterBitmapHas(bitmap, doc)` with an optional bitmap.
pub fn filter_bitmap_has(bitmap: Option<&FilterBitmap>, doc: i64) -> bool {
    bitmap.map(|bitmap| bitmap.has(doc)).unwrap_or(false)
}

/// Encode a `RoaringBitmap` as `RFBM` v3 (`rffilterbitmap-v3`) for Wave 2 builders.
pub fn encode_filter_bitmap_v3(total: u32, docs: impl IntoIterator<Item = u32>) -> Result<Vec<u8>> {
    let mut bitmap = RoaringBitmap::new();
    for doc in docs {
        if doc >= total {
            return Err(Error::new(format!("Filter bitmap doc {doc} exceeds total {total}.")));
        }
        bitmap.insert(doc);
    }
    encode_roaring_bitmap_v3(total, &bitmap)
}

/// Encode a pre-built `RoaringBitmap` as `RFBM` v3.
pub fn encode_roaring_bitmap_v3(total: u32, bitmap: &RoaringBitmap) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(12 + bitmap.serialized_size());
    out.extend_from_slice(FILTER_BITMAP_MAGIC);
    out.extend_from_slice(&3u32.to_le_bytes());
    out.extend_from_slice(&total.to_le_bytes());
    bitmap
        .serialize_into(&mut out)
        .map_err(|e| Error::new(format!("Failed to serialize Roaring filter bitmap: {e}")))?;
    Ok(out)
}

fn u32_at(bytes: &[u8], pos: usize) -> Result<u32> {
    if pos + 4 > bytes.len() {
        return Err(data_view_error());
    }
    Ok(u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4 bytes")))
}

/// `parseFilterBitmap(buffer)`; v1 stays zero-copy, v2 & v3 decode straight
/// into `RoaringBitmap` without dense expansion.
pub fn parse_filter_bitmap(bytes: Bytes) -> Result<FilterBitmap> {
    for (index, magic) in FILTER_BITMAP_MAGIC.iter().enumerate() {
        if bytes.get(index) != Some(magic) {
            return Err(Error::new("Unsupported Rangefind filter bitmap."));
        }
    }
    let version = u32_at(&bytes, 4)?;
    match version {
        1 => {
            let total = u32_at(&bytes, 8)?;
            let payload = bytes.slice(12, bytes.len());
            Ok(FilterBitmap::from_dense(total, payload))
        }
        2 => sparse_to_roaring(&bytes),
        3 => {
            let total = u32_at(&bytes, 8)?;
            let bitmap = RoaringBitmap::deserialize_from(&bytes[12..])
                .map_err(|e| Error::new(format!("Malformed Roaring filter bitmap v3: {e}")))?;
            if let Some(max) = bitmap.max() {
                if max >= total {
                    return Err(Error::new("Malformed Roaring filter bitmap v3: doc exceeds total."));
                }
            }
            Ok(FilterBitmap::from_roaring(total, bitmap))
        }
        _ => Err(Error::new(format!("Unsupported Rangefind filter bitmap version {version}."))),
    }
}

/// Decode legacy `RFBM` v2 sparse stream directly into a `RoaringBitmap`
/// without allocating up to 32 MiB of dense zeros.
fn sparse_to_roaring(raw: &[u8]) -> Result<FilterBitmap> {
    let total = u32_at(raw, 8)?;
    let len = (total as usize).div_ceil(8);
    let invalid = || Error::new("Malformed sparse filter bitmap.");
    if len > 32 * 1024 * 1024 {
        return Err(invalid());
    }
    let mut bitmap = RoaringBitmap::new();
    let mut src = raw[12..].iter().copied();
    let mut cursor = 0usize;
    while let Some(mut b) = src.next() {
        let mut gap = (b & 127) as usize;
        let mut shift = 7;
        while b >= 128 {
            if shift > 21 {
                return Err(invalid());
            }
            b = src.next().ok_or_else(invalid)?;
            if b == 0 {
                return Err(invalid());
            }
            gap |= ((b & 127) as usize) << shift;
            shift += 7;
        }
        cursor = cursor.checked_add(gap).ok_or_else(invalid)?;
        if cursor >= len {
            return Err(invalid());
        }
        let mut mask = src.next().filter(|v| *v != 0).ok_or_else(invalid)?;
        if cursor == len - 1 && total % 8 != 0 && mask >> (total % 8) != 0 {
            return Err(invalid());
        }
        let base = (cursor as u32) * 8;
        while mask != 0 {
            let tz = mask.trailing_zeros();
            let doc = base + tz;
            if doc >= total {
                return Err(invalid());
            }
            bitmap.insert(doc);
            mask &= mask - 1;
        }
        cursor += 1;
    }
    Ok(FilterBitmap::from_roaring(total, bitmap))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_and_roaring_v3_round_trip() {
        let parse = |tail: &[u8]| {
            let mut b = b"RFBM".to_vec();
            b.extend(2u32.to_le_bytes());
            b.extend(1041u32.to_le_bytes());
            b.extend(tail);
            parse_filter_bitmap(Bytes::new(b))
        };
        let bitmap = parse(&[0, 5, 129, 1, 1]).unwrap();
        assert!(bitmap.as_roaring().is_some());
        for i in -1..=1041 {
            assert_eq!(bitmap.has(i), matches!(i, 0 | 2 | 1040));
        }
        for bad in [&[128][..], &[0, 0], &[130, 1, 2], &[131, 1, 1], &[128, 0, 1], &[128, 128, 128, 128, 1, 1]] {
            assert!(parse(bad).is_err());
        }

        // RFBM v3 round-trip across huge sparse total (would be > 100 MiB dense!).
        let total = 1_000_000_000u32;
        let docs = [0u32, 42, 1024, 999_999_999];
        let encoded = encode_filter_bitmap_v3(total, docs).unwrap();
        assert!(encoded.len() < 128, "roaring v3 should stay tiny, got {} bytes", encoded.len());
        let decoded = parse_filter_bitmap(Bytes::new(encoded)).unwrap();
        assert_eq!(decoded.format(), FILTER_BITMAP_V3_FORMAT);
        for d in docs {
            assert!(decoded.has(d as i64));
        }
        assert!(!decoded.has(1));
        assert!(!decoded.has(total as i64));
    }
}
