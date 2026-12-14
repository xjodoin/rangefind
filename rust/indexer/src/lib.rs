//! Optional native kernels for the offline indexer. No native dependency
//! is needed by readers or by the portable JS build.
pub mod clique;
pub mod components;
pub mod delta;
pub mod roads;

use libdeflater::{CompressionLvl, Compressor};
use napi::{bindgen_prelude::BufferSlice, Env, Error, Result};
use napi_derive::napi;

fn err(e: impl std::fmt::Display) -> Error {
    Error::from_reason(e.to_string())
}

// Reuse one compression context per worker. Return a Node-owned allocation
// sized to the result so V8 can account for packed buffers immediately.
thread_local! {
    static ENCODER: std::cell::RefCell<Compressor> = std::cell::RefCell::new(
        Compressor::new(CompressionLvl::new(9).expect("valid gzip level"))
    );
}

#[napi]
pub fn compress_member<'a>(env: &'a Env, bytes: &[u8]) -> Result<BufferSlice<'a>> {
    ENCODER.with(|slot| {
        let mut encoder = slot.borrow_mut();
        let mut out = vec![0; encoder.gzip_compress_bound(bytes.len())];
        let n = encoder.gzip_compress(bytes, &mut out).map_err(err)?;
        BufferSlice::copy_from(env, &out[..n])
    })
}
