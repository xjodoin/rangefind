//! Per-peer PMA1 admission. Bind the work to the full epoch and the
//! authenticated Noise identity. A direct-indexed nonce table uses 32 MiB
//! only during minting; collisions are always checked against all birthday
//! bits plus `pair_difficulty` leading zero bits on `SHA256(seed || i || j)`.
use libp2p::PeerId;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

const DAY: u64 = 86_400_000;
const MIN_BIRTHDAY_BITS: u8 = 44;
const MAX_BIRTHDAY_BITS: u8 = 48;

fn clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn prefix(bytes: &[u8]) -> u64 {
    bytes.iter().take(6).fold(0, |a, &b| a * 256 + u64::from(b))
}
fn leading_zero_bits(digest: &[u8]) -> u32 {
    let mut bits = 0u32;
    for &byte in digest {
        if byte == 0 {
            bits += 8;
        } else {
            bits += byte.leading_zeros();
            break;
        }
    }
    bits
}
fn phase(peer: PeerId) -> u64 {
    prefix(&Sha256::digest(format!("rangefind-bond-phase-v1{peer}"))) % DAY
}
pub fn bucket(peer: PeerId) -> u64 {
    clock().saturating_sub(phase(peer)) / DAY
}
fn seed(peer: PeerId, epoch: &[u8; 32], day: u64, salt: u8) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"rangefind-bond-v1")
        .chain_update(epoch)
        .chain_update(day.to_be_bytes())
        .chain_update([salt])
        .chain_update(peer.to_string())
        .finalize()
        .into()
}
fn birthday(seed: &[u8; 32], i: u32, bits: u8) -> u64 {
    prefix(
        &Sha256::new()
            .chain_update(seed)
            .chain_update(i.to_be_bytes())
            .finalize(),
    ) & ((1u64 << bits) - 1)
}
fn pair_digest(seed: &[u8; 32], i: u32, j: u32) -> [u8; 32] {
    Sha256::new()
        .chain_update(seed)
        .chain_update(i.to_be_bytes())
        .chain_update(j.to_be_bytes())
        .finalize()
        .into()
}
pub fn verify(peer: PeerId, epoch: &[u8; 32], b: &[u8]) -> Option<u64> {
    if b.get(..4)? != b"PMA1" || b.get(4..12)? != &epoch[..8] {
        return None;
    }
    let mut tail = &b[12..];
    let day = crate::varint::var(&mut tail)?;
    let end = (day.checked_add(1)?)
        .checked_mul(DAY)?
        .checked_add(phase(peer) + 3_600_000)?;
    if day > bucket(peer) || end < clock() || tail.len() != 11 {
        return None;
    }
    let birthday_bits = tail[0];
    let pair_difficulty = tail[1];
    if !(MIN_BIRTHDAY_BITS..=MAX_BIRTHDAY_BITS).contains(&birthday_bits) {
        return None;
    }
    let key = seed(peer, epoch, day, tail[2]);
    let i = u32::from_be_bytes(tail[3..7].try_into().ok()?);
    let j = u32::from_be_bytes(tail[7..].try_into().ok()?);
    if i == j || birthday(&key, i, birthday_bits) != birthday(&key, j, birthday_bits) {
        return None;
    }
    if pair_difficulty > 0 && leading_zero_bits(&pair_digest(&key, i, j)) < u32::from(pair_difficulty)
    {
        return None;
    }
    Some(end)
}
pub fn current(end: u64) -> bool {
    clock() < end
}
pub fn mint(peer: PeerId, epoch: [u8; 32], day: u64, cancel: impl Fn() -> bool) -> Option<Vec<u8>> {
    let mut table = vec![u32::MAX; 1 << 23];
    for salt in 0..8 {
        if salt != 0 {
            table.fill(u32::MAX);
        }
        let key = seed(peer, &epoch, day, salt);
        for i in 0..1 << 24 {
            if i % 16384 == 0 && cancel() {
                return None;
            }
            let value = birthday(&key, i, MIN_BIRTHDAY_BITS);
            let slot = (value as usize) & (table.len() - 1);
            let j = std::mem::replace(&mut table[slot], i);
            if j != u32::MAX && birthday(&key, j, MIN_BIRTHDAY_BITS) == value {
                let mut out = b"PMA1".to_vec();
                out.extend_from_slice(&epoch[..8]);
                crate::varint::put(&mut out, day);
                out.extend_from_slice(&[MIN_BIRTHDAY_BITS, 0, salt]);
                out.extend_from_slice(&j.to_be_bytes());
                out.extend_from_slice(&i.to_be_bytes());
                return Some(out);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leading_zero_bits_counts_correctly() {
        assert_eq!(leading_zero_bits(&[0x00, 0x0f, 0xff]), 12);
        assert_eq!(leading_zero_bits(&[0x80, 0x00]), 0);
        assert_eq!(leading_zero_bits(&[0x00, 0x00]), 16);
    }

    #[test]
    fn verify_rejects_bad_pair_difficulty_and_low_birthday_bits() {
        let peer = PeerId::random();
        let epoch = [0x42u8; 32];
        let day = bucket(peer);
        let mut msg = b"PMA1".to_vec();
        msg.extend_from_slice(&epoch[..8]);
        crate::varint::put(&mut msg, day);
        msg.extend_from_slice(&[43, 0, 0]);
        msg.extend_from_slice(&1u32.to_be_bytes());
        msg.extend_from_slice(&2u32.to_be_bytes());
        assert!(verify(peer, &epoch, &msg).is_none());
    }
}
