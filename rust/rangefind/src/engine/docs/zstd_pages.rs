//! Shared synthetic page dictionary. Reuse the same decoder throughout one load
//! batch. No additional network fetch or unbounded per-shard decoder cache.
use crate::{
    error::{Error, Result},
    pointer::Pointer,
    util::bytes::Bytes,
};
const DICT: &[u8] = include_bytes!("rfpc-v2.dict");
const DICT_ID: &str = "837bb392468d0d9864202426";
use serde_json::Value;
use std::cell::RefCell;

#[derive(Default)]
pub(super) struct Decoder(RefCell<Option<zstd::bulk::Decompressor<'static>>>);

impl Decoder {
    pub fn inflate(
        &self,
        meta: &Value,
        bytes: &Bytes,
        pointer: &Pointer,
        label: &str,
        verify: bool,
    ) -> Result<Bytes> {
        if meta["compression"] != "gzip-or-zstd-v2" || bytes.starts_with(&[31, 139]) {
            return super::inflate_object(bytes, pointer, label, verify);
        }
        if verify {
            crate::codec::verify_pointer(bytes, pointer, label)?;
        }
        let invalid = || Error::new(format!("Invalid zstd document page {label}"));
        let length = pointer
            .logical_length
            .filter(|&n| n > 0 && n <= super::super::io::DEFAULT_MAX_INFLATE_BYTES)
            .ok_or_else(invalid)? as usize;
        if zstd::zstd_safe::get_frame_content_size(bytes)
            .ok()
            .flatten()
            != Some(length as u64)
        {
            return Err(invalid());
        }
        if meta["dictionary"] != DICT_ID {
            return Err(invalid());
        }
        let mut slot = self.0.borrow_mut();
        if slot.is_none() {
            *slot = Some(zstd::bulk::Decompressor::with_dictionary(DICT).map_err(|_| invalid())?);
        }
        let out = slot
            .as_mut()
            .unwrap()
            .decompress(bytes, length)
            .map_err(|_| invalid())?;
        if out.len() != length {
            return Err(invalid());
        }
        Ok(Bytes::new(out))
    }
}

#[test]
fn reject_mismatched_page_length_and_bad_dictionary() {
    let input = b"sample record";
    let dict = DICT;
    let data = Bytes::new(
        zstd::bulk::Compressor::with_dictionary(6, dict)
            .unwrap()
            .compress(input)
            .unwrap(),
    );
    let meta = serde_json::json!({"compression":"gzip-or-zstd-v2","dictionary":DICT_ID});
    let mut p = Pointer::new("p", 0, data.len() as u64);
    let reader = Decoder::default();
    p.logical_length = Some(1);
    assert!(reader.inflate(&meta, &data, &p, "test", false).is_err());
    p.logical_length = Some(input.len() as u64);
    assert_eq!(
        &*reader.inflate(&meta, &data, &p, "test", false).unwrap(),
        input
    );
    let bad = serde_json::json!({"compression":"gzip-or-zstd-v2","dictionary":"!!!"});
    assert!(Decoder::default()
        .inflate(&bad, &data, &p, "test", false)
        .is_err());
}
