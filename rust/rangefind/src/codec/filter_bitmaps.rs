//! Filter bitmaps (`rffilterbitmap-v1`) — `parseFilterBitmap` and
//! `filterBitmapHas` from `src/filter_bitmaps.js`.

use super::binary::FILTER_BITMAP_MAGIC;
use super::postings::data_view_error;
use crate::error::{Error, Result};
use crate::util::bytes::Bytes;

pub const FILTER_BITMAP_FORMAT: &str = "rffilterbitmap-v1";

#[derive(Clone, Debug)]
pub struct FilterBitmap {
    pub total: u32,
    pub bytes: Bytes,
}

impl FilterBitmap {
    pub fn format(&self) -> &'static str {
        FILTER_BITMAP_FORMAT
    }

    /// `filterBitmapHas(bitmap, doc)`.
    pub fn has(&self, doc: i64) -> bool {
        if doc < 0 || doc >= self.total as i64 {
            return false;
        }
        let byte = self.bytes.get((doc >> 3) as usize).copied().unwrap_or(0);
        byte & (1u8 << (doc & 7)) != 0
    }
}

/// `filterBitmapHas(bitmap, doc)` with an optional bitmap.
pub fn filter_bitmap_has(bitmap: Option<&FilterBitmap>, doc: i64) -> bool {
    bitmap.map(|bitmap| bitmap.has(doc)).unwrap_or(false)
}

fn u32_at(bytes: &[u8], pos: usize) -> Result<u32> {
    if pos + 4 > bytes.len() {
        return Err(data_view_error());
    }
    Ok(u32::from_le_bytes(
        bytes[pos..pos + 4].try_into().expect("4 bytes"),
    ))
}

/// `parseFilterBitmap(buffer)`; `bytes` stays a zero-copy view.
pub fn parse_filter_bitmap(bytes: Bytes) -> Result<FilterBitmap> {
    for (index, magic) in FILTER_BITMAP_MAGIC.iter().enumerate() {
        if bytes.get(index) != Some(magic) {
            return Err(Error::new("Unsupported Rangefind filter bitmap."));
        }
    }
    let version = u32_at(&bytes, 4)?;
    if version == 2 {
        return sparse(&bytes);
    }
    if version != 1 {
        return Err(Error::new(format!(
            "Unsupported Rangefind filter bitmap version {version}."
        )));
    }
    let total = u32_at(&bytes, 8)?;
    let payload = bytes.slice(12, bytes.len());
    Ok(FilterBitmap {
        total,
        bytes: payload,
    })
}

fn sparse(raw: &[u8]) -> Result<FilterBitmap> {
    let total = u32_at(raw, 8)?;
    let len = (total as usize).div_ceil(8);
    let invalid = || Error::new("Malformed sparse filter bitmap.");
    if len > 32 * 1024 * 1024 {
        return Err(invalid());
    }
    let mut dense = vec![0u8; len];
    let mut src = raw[12..].iter().copied();
    let mut cursor = 0;
    while let Some(mut b) = src.next() {
        // Writer caps the decoded byte count at 2^25.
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
        cursor += gap;
        let mask = src.next().filter(|v| *v != 0).ok_or_else(invalid)?;
        *dense.get_mut(cursor).ok_or_else(invalid)? = mask;
        cursor += 1;
    }
    if total % 8 != 0 && dense[len - 1] >> (total % 8) != 0 {
        return Err(invalid());
    }
    Ok(FilterBitmap {
        total,
        bytes: Bytes::new(dense),
    })
}

#[test]
fn sparse_and_dense_have_identical_membership() {
    let parse = |tail: &[u8]| {
        let mut b = b"RFBM".to_vec();
        b.extend(2u32.to_le_bytes());
        b.extend(1041u32.to_le_bytes());
        b.extend(tail);
        parse_filter_bitmap(Bytes::new(b))
    };
    let bitmap = parse(&[0, 5, 129, 1, 1]).unwrap();
    for i in -1..=1041 {
        assert_eq!(bitmap.has(i), matches!(i, 0 | 2 | 1040));
    }
    for bad in [
        &[128][..],
        &[0, 0],
        &[130, 1, 2],
        &[131, 1, 1],
        &[128, 0, 1],
        &[128, 128, 128, 128, 1, 1],
    ] {
        assert!(parse(bad).is_err());
    }
}
