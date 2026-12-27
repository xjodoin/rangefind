//! Optional native kernels for the offline indexer. No native dependency
//! is needed by readers or by the portable JS build.
pub mod clique;
pub mod components;
pub mod delta;
pub mod roads;

use libdeflater::{CompressionLvl, Compressor};
use napi::{
    bindgen_prelude::{Buffer, BufferSlice, Uint8Array},
    Env, Error, Result,
};
use napi_derive::napi;
use rayon::prelude::*;
use std::cell::RefCell;

const DEFAULT_GZIP_LEVEL: i32 = 6;
const DEFAULT_ZSTD_LEVEL: i32 = 3;

fn err(e: impl std::fmt::Display) -> Error {
    Error::from_reason(e.to_string())
}

// Reuse one compressor and scratch buffer per worker thread.
thread_local! {
    static GZIP_CTX: RefCell<(i32, Compressor, Vec<u8>)> = RefCell::new((
        DEFAULT_GZIP_LEVEL,
        Compressor::new(CompressionLvl::new(DEFAULT_GZIP_LEVEL).expect("valid gzip level")),
        Vec::new(),
    ));
    static ZSTD_CTX: RefCell<(i32, zstd::bulk::Compressor<'static>, Vec<u8>)> = RefCell::new((
        DEFAULT_ZSTD_LEVEL,
        zstd::bulk::Compressor::new(DEFAULT_ZSTD_LEVEL).expect("valid zstd level"),
        Vec::new(),
    ));
}

fn resolve_gzip_level(level: Option<u32>) -> Result<i32> {
    let lvl = match level {
        Some(v) => i32::try_from(v).map_err(|_| err("Invalid gzip level"))?,
        None => DEFAULT_GZIP_LEVEL,
    };
    if CompressionLvl::new(lvl).is_err() {
        return Err(err(format!("Invalid gzip level: {lvl} (expected 0..=12)")));
    }
    Ok(lvl)
}

fn resolve_zstd_level(level: Option<i32>) -> Result<i32> {
    let lvl = level.unwrap_or(DEFAULT_ZSTD_LEVEL);
    let range = zstd::compression_level_range();
    if !range.contains(&lvl) {
        return Err(err(format!(
            "Invalid zstd level: {lvl} (expected {}..={})",
            range.start(),
            range.end()
        )));
    }
    Ok(lvl)
}

fn with_gzip_scratch<R>(
    bytes: &[u8],
    lvl: i32,
    f: impl FnOnce(&[u8]) -> Result<R>,
) -> Result<R> {
    GZIP_CTX.with(|slot| {
        let mut guard = slot.borrow_mut();
        let (cached_lvl, encoder, scratch) = &mut *guard;
        if *cached_lvl != lvl {
            let level = CompressionLvl::new(lvl)
                .map_err(|_| err(format!("Invalid gzip level: {lvl} (expected 0..=12)")))?;
            *encoder = Compressor::new(level);
            *cached_lvl = lvl;
        }
        let bound = encoder.gzip_compress_bound(bytes.len());
        if scratch.len() < bound {
            scratch.resize(bound, 0);
        }
        let n = encoder.gzip_compress(bytes, scratch).map_err(err)?;
        f(&scratch[..n])
    })
}

fn compress_zstd_vec(bytes: &[u8], lvl: i32) -> Result<Vec<u8>> {
    ZSTD_CTX.with(|slot| {
        let mut guard = slot.borrow_mut();
        let (cached_lvl, encoder, scratch) = &mut *guard;
        if *cached_lvl != lvl {
            encoder.set_compression_level(lvl).map_err(err)?;
            *cached_lvl = lvl;
        }
        let bound = zstd::zstd_safe::compress_bound(bytes.len());
        let cap = scratch.capacity();
        if cap < bound {
            scratch.reserve(bound - cap);
        }
        scratch.clear();
        let n = encoder.compress_to_buffer(bytes, scratch).map_err(err)?;
        Ok(scratch[..n].to_vec())
    })
}

pub fn compress_members_gzip_raw(items: &[&[u8]], level: i32) -> Result<Vec<Vec<u8>>> {
    let lvl = resolve_gzip_level(Some(u32::try_from(level).map_err(err)?))?;
    let total_bytes: usize = items.iter().map(|b| b.len()).sum();
    if items.len() >= 4 && total_bytes >= 64 * 1024 {
        items
            .par_iter()
            .map(|&bytes| with_gzip_scratch(bytes, lvl, |out| Ok(out.to_vec())))
            .collect()
    } else {
        items
            .iter()
            .map(|&bytes| with_gzip_scratch(bytes, lvl, |out| Ok(out.to_vec())))
            .collect()
    }
}

pub fn compress_members_zstd_raw(items: &[&[u8]], level: i32) -> Result<Vec<Vec<u8>>> {
    let lvl = resolve_zstd_level(Some(level))?;
    let total_bytes: usize = items.iter().map(|b| b.len()).sum();
    if items.len() >= 4 && total_bytes >= 64 * 1024 {
        items
            .par_iter()
            .map(|&bytes| compress_zstd_vec(bytes, lvl))
            .collect()
    } else {
        items
            .iter()
            .map(|&bytes| compress_zstd_vec(bytes, lvl))
            .collect()
    }
}

#[napi]
pub fn compress_member<'a>(
    env: &'a Env,
    bytes: &[u8],
    level: Option<u32>,
) -> Result<BufferSlice<'a>> {
    let lvl = resolve_gzip_level(level)?;
    with_gzip_scratch(bytes, lvl, |out| BufferSlice::copy_from(env, out))
}

#[napi]
pub fn compress_members(items: Vec<Uint8Array>, level: Option<u32>) -> Result<Vec<Buffer>> {
    let lvl = resolve_gzip_level(level)?;
    let slices: Vec<&[u8]> = items.iter().map(|b| b.as_ref()).collect();
    compress_members_gzip_raw(&slices, lvl).map(|v| v.into_iter().map(Buffer::from).collect())
}

#[napi]
pub fn compress_members_zstd(items: Vec<Uint8Array>, level: Option<i32>) -> Result<Vec<Buffer>> {
    let lvl = resolve_zstd_level(level)?;
    let slices: Vec<&[u8]> = items.iter().map(|b| b.as_ref()).collect();
    compress_members_zstd_raw(&slices, lvl).map(|v| v.into_iter().map(Buffer::from).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use std::io::Read;

    #[test]
    fn batch_gzip_roundtrip_and_levels() {
        let inputs: Vec<Vec<u8>> = (0..8)
            .map(|i| format!("member-{i}: {}", "rangefind road index payload ".repeat(1200)).into_bytes())
            .collect();
        let refs: Vec<&[u8]> = inputs.iter().map(|v| v.as_slice()).collect();
        let packed6 = compress_members_gzip_raw(&refs, 6).unwrap();
        let packed9 = compress_members_gzip_raw(&refs, 9).unwrap();
        assert_eq!(packed6.len(), inputs.len());
        assert_eq!(packed9.len(), inputs.len());
        for (orig, gz) in inputs.iter().zip(&packed6) {
            let mut decoded = Vec::new();
            GzDecoder::new(gz.as_slice()).read_to_end(&mut decoded).unwrap();
            assert_eq!(&decoded, orig);
        }
        assert!(resolve_gzip_level(Some(13)).is_err());
    }

    #[test]
    fn batch_zstd_roundtrip_and_levels() {
        let inputs: Vec<Vec<u8>> = (0..8)
            .map(|i| format!("zstd-{i}: {}", "rangefind road index payload ".repeat(1200)).into_bytes())
            .collect();
        let refs: Vec<&[u8]> = inputs.iter().map(|v| v.as_slice()).collect();
        let packed = compress_members_zstd_raw(&refs, 3).unwrap();
        assert_eq!(packed.len(), inputs.len());
        for (orig, zs) in inputs.iter().zip(&packed) {
            let decoded = zstd::decode_all(zs.as_slice()).unwrap();
            assert_eq!(&decoded, orig);
        }
        assert!(resolve_zstd_level(Some(99)).is_err());
    }
}
