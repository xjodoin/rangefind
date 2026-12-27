//! Reusable Zstd page decompression backed by the engine's cached `DCtx`
//! (supports both the built-in `rfpc-v2.dict` and custom per-corpus dicts
//! loaded once from manifest/pack!).

use crate::engine::io::{is_zstd, CachedZstdDecoder, DEFAULT_MAX_INFLATE_BYTES};
use crate::error::{Error, Result};
use crate::pointer::Pointer;
use crate::util::bytes::Bytes;
use serde_json::Value;

const DICT: &[u8] = include_bytes!("rfpc-v2.dict");
const DICT_ID: &str = "837bb392468d0d9864202426";

pub(super) fn inflate_page_with_cached_dctx(
    dctx: &CachedZstdDecoder,
    meta: &Value,
    bytes: &Bytes,
    pointer: &Pointer,
    label: &str,
    verify: bool,
    custom_dict: Option<(&str, &[u8])>,
) -> Result<Bytes> {
    if !is_zstd(bytes) {
        return super::inflate_object(bytes, pointer, label, verify);
    }
    if verify {
        crate::codec::verify_pointer(bytes, pointer, label)?;
    }
    let invalid = || Error::new(format!("Invalid zstd document page {label}"));
    let length = pointer
        .logical_length
        .filter(|&n| n > 0 && n <= DEFAULT_MAX_INFLATE_BYTES)
        .ok_or_else(invalid)? as usize;

    let meta_dict = meta.get("dictionary").and_then(Value::as_str);
    if let Some((cid, cbytes)) = custom_dict {
        if meta_dict == Some(cid) {
            return dctx.decompress_with_dict(bytes, cid, cbytes, length, DEFAULT_MAX_INFLATE_BYTES);
        }
    }
    if meta["compression"] == "gzip-or-zstd-v2" {
        if meta_dict != Some(DICT_ID) {
            return Err(invalid());
        }
        return dctx.decompress_with_dict(bytes, DICT_ID, DICT, length, DEFAULT_MAX_INFLATE_BYTES);
    }
    // Plain (dictionary-less) Zstd page (e.g. RFPC v4 zstd).
    dctx.reset_no_dict();
    dctx.decompress(bytes, Some(length), DEFAULT_MAX_INFLATE_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_dctx_reuses_dictionary_and_rejects_bad_length() {
        let input = b"sample record repeated repeated repeated";
        let data = Bytes::new(
            zstd::bulk::Compressor::with_dictionary(6, DICT)
                .unwrap()
                .compress(input)
                .unwrap(),
        );
        let meta = serde_json::json!({"compression":"gzip-or-zstd-v2","dictionary":DICT_ID});
        let mut p = Pointer::new("p", 0, data.len() as u64);
        let dctx = CachedZstdDecoder::default();
        p.logical_length = Some(1);
        assert!(inflate_page_with_cached_dctx(&dctx, &meta, &data, &p, "test", false, None).is_err());
        p.logical_length = Some(input.len() as u64);
        assert_eq!(&*inflate_page_with_cached_dctx(&dctx, &meta, &data, &p, "test", false, None).unwrap(), input);
        // Second call reuses the already-loaded DCtx dictionary.
        assert_eq!(&*inflate_page_with_cached_dctx(&dctx, &meta, &data, &p, "test", false, None).unwrap(), input);
        let bad = serde_json::json!({"compression":"gzip-or-zstd-v2","dictionary":"!!!"});
        assert!(inflate_page_with_cached_dctx(&dctx, &bad, &data, &p, "test", false, None).is_err());
    }
}
