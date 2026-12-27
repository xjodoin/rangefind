//! Checksummed object verification (`rfbp-v1` SHA-256 and v2 inline XXH3-64).

use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::pointer::Pointer;
use crate::util::bytes::hex;

pub const OBJECT_STORE_FORMAT: &str = "rfobject-v1";
pub const OBJECT_POINTER_FORMAT: &str = "rfbp-v1";
pub const OBJECT_CHECKSUM_ALGORITHM: &str = "sha256";
pub const OBJECT_CHECKSUM_XXH3: &str = "xxh3-64";

/// Lower-case hex SHA-256 (`sha256Hex`).
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// Fast 64-bit XXH3 checksum used by Rangefind 2.0 formats.
#[inline]
pub fn xxh3_64(bytes: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(bytes)
}

/// Verify `bytes` against `pointer`'s `xxh3-64` (preferred, decoded from raw
/// 8-byte wire headers) or legacy `sha256` hex checksum.
pub fn verify_pointer(bytes: &[u8], pointer: &Pointer, label: &str) -> Result<()> {
    let checksum = match pointer.checksum.as_ref().filter(|checksum| !checksum.value.is_empty()) {
        Some(checksum) => checksum,
        None => return Err(Error::new(format!("Rangefind missing checksum for {label}."))),
    };
    let algorithm = if checksum.algorithm.is_empty() { OBJECT_CHECKSUM_ALGORITHM } else { &checksum.algorithm };
    if algorithm == OBJECT_CHECKSUM_XXH3 {
        let expected = u64::from_str_radix(&checksum.value, 16)
            .map_err(|_| Error::new(format!("Rangefind invalid xxh3 checksum for {label}.")))?;
        if xxh3_64(bytes) != expected {
            return Err(Error::new(format!("Rangefind checksum mismatch for {label}.")));
        }
        return Ok(());
    }
    if algorithm != OBJECT_CHECKSUM_ALGORITHM {
        return Err(Error::new(format!("Rangefind unsupported checksum {algorithm} for {label}.")));
    }
    if sha256_hex(bytes) != *checksum.value {
        return Err(Error::new(format!("Rangefind checksum mismatch for {label}.")));
    }
    Ok(())
}
