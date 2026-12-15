//! Per-peer PMA1 admission. Bind the work to the full epoch and the
//! authenticated Noise identity. A direct-indexed nonce table uses 32 MiB
//! only during minting; collisions are always checked against all 44 bits.
use libp2p::PeerId;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
const DAY: u64 = 86_400_000;
fn clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn prefix(bytes: &[u8]) -> u64 {
    bytes.iter().take(6).fold(0, |a, &b| a * 256 + u64::from(b))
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
fn birthday(seed: &[u8; 32], i: u32) -> u64 {
    prefix(
        &Sha256::new()
            .chain_update(seed)
            .chain_update(i.to_be_bytes())
            .finalize(),
    ) & ((1 << 44) - 1)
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
    if day > bucket(peer) || end < clock() || tail.len() != 11 || tail[..2] != [44, 0] {
        return None;
    }
    let key = seed(peer, epoch, day, tail[2]);
    let i = u32::from_be_bytes(tail[3..7].try_into().ok()?);
    let j = u32::from_be_bytes(tail[7..].try_into().ok()?);
    (i != j && birthday(&key, i) == birthday(&key, j)).then_some(end)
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
            let value = birthday(&key, i);
            let slot = (value as usize) & (table.len() - 1);
            let j = std::mem::replace(&mut table[slot], i);
            if j != u32::MAX && birthday(&key, j) == value {
                let mut out = b"PMA1".to_vec();
                out.extend_from_slice(&epoch[..8]);
                crate::varint::put(&mut out, day);
                out.extend_from_slice(&[44, 0, salt]);
                out.extend_from_slice(&j.to_be_bytes());
                out.extend_from_slice(&i.to_be_bytes());
                return Some(out);
            }
        }
    }
    None
}
