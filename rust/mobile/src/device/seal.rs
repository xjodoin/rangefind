//! PME1 envelopes: one AES-256-GCM body, independently wrapped for each device.
use super::*;
use aes_gcm::{
    aead::{Aead, Payload},
    Aes256Gcm, KeyInit, Nonce,
};

type Failure = (&'static str, &'static str);
const DAMAGED: Failure = (
    UNREADABLE,
    "These bytes are not a sealed job this version can read. Ask the dispatcher for a fresh one.",
);
const OTHER:Failure=("sealed-for-another-device","This job was sealed for another device. Ask the dispatcher to enrol this device and send it again.");
const MAGIC: &[u8] = b"PME1\x01";

fn wrap_key(private: &StaticSecret, peer: Key, recipient: &Key) -> Result<Zeroizing<Key>, String> {
    let dh = shared(private, peer)?;
    let mut info = b"pulsemesh/seal/1".to_vec();
    info.extend(recipient);
    Ok(derive(dh.as_bytes(), &info))
}
fn append(out: &mut Vec<u8>, key: &Key, msg: &[u8]) -> Result<(), String> {
    let iv = random::<12>();
    let encrypted = Aes256Gcm::new(key.into())
        .encrypt(
            Nonce::from_slice(&iv),
            Payload {
                msg,
                aad: &out[..37],
            },
        )
        .map_err(|_| "Cannot encrypt ticket")?;
    out.extend(iv);
    out.extend(encrypted);
    Ok(())
}
pub(super) fn seal(inner: &[u8], keys: &[Key]) -> Result<Vec<u8>, String> {
    if inner.is_empty() || !(1..=16).contains(&keys.len()) {
        return Err("A sealed ticket needs content and 1 to 16 recipients.".into());
    }
    let ephemeral = StaticSecret::random_from_rng(OsRng);
    let mut out = MAGIC.to_vec();
    out.extend(PublicKey::from(&ephemeral).as_bytes());
    out.push(keys.len() as u8);
    let content = Zeroizing::new(random::<32>());
    for recipient in keys {
        let key = wrap_key(&ephemeral, *recipient, recipient)?;
        out.extend(fingerprint(recipient));
        append(&mut out, &key, &*content)?;
    }
    append(&mut out, &content, inner)?;
    Ok(out)
}
pub(super) struct Envelope<'a> {
    ephemeral: Key,
    wraps: &'a [u8],
    body: &'a [u8],
}
pub(super) fn header(raw: &[u8]) -> Result<Envelope<'_>, String> {
    let mut r = Reader(raw);
    r.expect(MAGIC)?;
    let ephemeral = r.array()?;
    let count = r.var()?;
    if !(1..=16).contains(&count) {
        return Err("Invalid recipient count".into());
    }
    let wraps = r.take(count as usize * 64)?;
    if r.0.len() <= 28 {
        return Err("Missing sealed content".into());
    }
    Ok(Envelope {
        ephemeral,
        wraps,
        body: r.0,
    })
}
pub(super) fn open(raw: &[u8], private: &StaticSecret) -> Result<Zeroizing<Vec<u8>>, Failure> {
    let envelope = header(raw).map_err(|_| DAMAGED)?;
    let recipient = PublicKey::from(private).to_bytes();
    let hint = fingerprint(&recipient);
    let key = wrap_key(private, envelope.ephemeral, &recipient).map_err(|_| DAMAGED)?;
    let decrypt = |key: &[u8], data: &[u8]| {
        Aes256Gcm::new_from_slice(key)
            .map_err(|_| DAMAGED)?
            .decrypt(
                Nonce::from_slice(&data[..12]),
                Payload {
                    aad: &raw[..37],
                    msg: &data[12..],
                },
            )
            .map(Zeroizing::new)
            .map_err(|_| DAMAGED)
    };
    // A hint is unauthenticated. Try remaining recipients if it was modified.
    for first in [true, false] {
        for entry in envelope
            .wraps
            .as_chunks::<64>()
            .0
            .iter()
            .filter(|e| (e[..4] == hint) == first)
        {
            if let Ok(content) = decrypt(&*key, &entry[4..]) {
                return decrypt(&content, envelope.body);
            }
        }
    }
    Err(OTHER)
}
