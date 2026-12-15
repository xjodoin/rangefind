//! PulseMesh threads v1. Authenticate the envelope before decrypting and
//! verify the publisher signature separately (followers know the AEAD key).
use super::*;
use aes_gcm::{
    aead::{Aead, Payload},
    Aes256Gcm, KeyInit, Nonce,
};
use ed25519_dalek::{Signature, Signer, VerifyingKey};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use zeroize::Zeroizing;

pub(super) struct Reader<'a>(pub &'a [u8]);
impl<'a> Reader<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let (bytes, left) = self.0.split_at_checked(n).ok_or("truncated record")?;
        self.0 = left;
        Ok(bytes)
    }
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        self.take(N)?.try_into().map_err(|_| "bad length".into())
    }
    pub fn var(&mut self) -> Result<u64, String> {
        let mut n = 0;
        for i in 0..8 {
            let b = self.take(1)?[0];
            n |= u64::from(b & 127) << (7 * i);
            if b < 128 && (i == 0 || b != 0) && n < (1 << 53) {
                return Ok(n);
            }
        }
        Err("bad varint".into())
    }
    pub fn count(&mut self, limit: usize) -> Result<usize, String> {
        let n = self.var()?;
        if n > limit as u64 {
            return Err("count too large".into());
        }
        Ok(n as usize)
    }
    pub fn check(&mut self, prefix: &[u8]) -> Result<(), String> {
        if self.take(prefix.len())? != prefix {
            return Err("unexpected header".into());
        }
        Ok(())
    }
    pub fn end(&self) -> Result<(), String> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err("trailing data".into())
        }
    }
}
pub(super) fn var(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8)
}
pub(super) fn derive(secret: &[u8], info: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut bytes = Zeroizing::new([0; 32]);
    Hkdf::<Sha256>::new(None, secret)
        .expand(info, bytes.as_mut())
        .expect("32 byte key");
    bytes
}
pub(super) fn seal(key: &[u8; 32], aad: &[u8], msg: &[u8]) -> Result<Vec<u8>, String> {
    let nonce: [u8; 12] = rand::random();
    let mut out = nonce.to_vec();
    out.extend(
        Aes256Gcm::new(key.into())
            .encrypt(Nonce::from_slice(&nonce), Payload { msg, aad })
            .map_err(|_| "encryption failed")?,
    );
    Ok(out)
}
pub(super) fn capability(seed: &[u8; 32]) -> Zeroizing<[u8; 32]> {
    derive(seed, b"pulsemesh/thread/capability/1")
}
type Auth = Hmac<Sha256>;
pub(super) struct Link {
    pub epoch: [u8; 32],
    pub end: u64,
    pub delegated: bool,
    pub root: VerifyingKey,
    key: Zeroizing<[u8; 32]>,
    topic: Zeroizing<[u8; 32]>,
    admission: Zeroizing<[u8; 32]>,
}
impl Link {
    pub fn new(raw: &[u8], epoch: [u8; 32], now: u64) -> Result<Self, String> {
        let mut r = Reader(raw);
        r.check(&[1])?;
        let flags = r.take(1)?[0];
        let secret = r.take(32)?;
        let root = VerifyingKey::from_bytes(&r.array()?).map_err(|_| "bad verification key")?;
        r.check(&epoch[..8])?;
        let end = u32::from_be_bytes(r.array()?) as u64;
        r.end()?;
        if flags > 1 || end < now || root.is_weak() {
            return Err("invalid or expired link".into());
        }
        Ok(Self {
            epoch,
            end,
            delegated: flags == 1,
            root,
            key: derive(secret, b"pulsemesh/thread/content/1"),
            topic: derive(secret, b"pulsemesh/thread/topic/1"),
            admission: derive(secret, b"pulsemesh/thread/admission/1"),
        })
    }
    pub fn tag(&self, window: u64) -> [u8; 8] {
        let mut mac = <Auth as Mac>::new_from_slice(&*self.topic).expect("32 byte key");
        mac.update(b"pulsemesh/thread/1");
        mac.update(&self.epoch);
        mac.update(&window.to_be_bytes());
        mac.finalize().into_bytes()[..8].try_into().unwrap()
    }
    pub fn tags(&self, now: u64) -> [[u8; 8]; 3] {
        let win = now / 300;
        [win.saturating_sub(1), win, win + 1].map(|w| self.tag(w))
    }
    pub fn address(&self, tag: &[u8]) -> String {
        format!(
            "/rangefind/pulsemesh/1/t/{}/{}",
            hex::encode(&self.epoch[..8]),
            hex::encode(tag)
        )
    }
    fn mac(&self, aad: &[u8], sealed: &[u8]) -> Auth {
        let mut h = <Auth as Mac>::new_from_slice(&*self.admission).expect("32 byte key");
        h.update(b"pulsemesh/thread/admission/1");
        h.update(aad);
        h.update(sealed);
        h
    }
    pub fn encode(
        &self,
        cursor: &Cursor,
        now: u64,
        mut body: Vec<u8>,
        key: Option<&SigningKey>,
    ) -> Result<Vec<u8>, String> {
        if now > self.end {
            return Err("run-expired".into());
        }
        let mut out = b"PMT1".to_vec();
        out.extend(&self.epoch[..8]);
        out.extend(self.tag(now / 300));
        var(&mut out, cursor.generation);
        var(&mut out, cursor.seq + 1);
        out.extend(cursor.hash);
        if let Some(k) = key {
            body.extend(k.sign(&message(&out, &body)).to_bytes())
        }
        let sealed = seal(&self.key, &out, &body)?;
        let tag = self.mac(&out, &sealed).finalize().into_bytes();
        var(&mut out, sealed.len() as u64);
        out.extend(sealed);
        out.extend(&tag[..16]);
        if out.len() > 320 {
            return Err("thread record too large".into());
        }
        Ok(out)
    }
    pub fn open(&self, p: &Packet<'_>, now: u64) -> Result<Vec<u8>, String> {
        if now > self.end || p.aad[4..12] != self.epoch[..8] || !self.tags(now).contains(&p.tag) {
            return Err("unknown tag".into());
        }
        self.mac(p.aad, p.cipher)
            .verify_truncated_left(p.auth)
            .map_err(|_| "bad admission")?;
        let (iv, msg) = p.cipher.split_at(12);
        Aes256Gcm::new((&*self.key).into())
            .decrypt(Nonce::from_slice(iv), Payload { msg, aad: p.aad })
            .map_err(|_| "invalid ciphertext".into())
    }
}
fn message(aad: &[u8], body: &[u8]) -> Vec<u8> {
    [
        b"pulsemesh/thread/record-signature/1".as_slice(),
        &Sha256::digest(aad),
        body,
    ]
    .concat()
}
#[derive(Default, Clone)]
pub(super) struct Cursor {
    pub generation: u64,
    pub seq: u64,
    pub hash: [u8; 16],
}
pub(super) struct Packet<'a> {
    pub raw: &'a [u8],
    pub tag: [u8; 8],
    pub cursor: Cursor,
    pub previous: [u8; 16],
    aad: &'a [u8],
    cipher: &'a [u8],
    auth: &'a [u8],
}
impl<'a> Packet<'a> {
    pub fn read(r: &mut Reader<'a>) -> Result<Self, String> {
        let bytes = r.0;
        r.check(b"PMT1")?;
        r.take(8)?;
        let tag = r.array()?;
        let generation = r.var()?;
        let seq = r.var()?;
        if generation == 0 || generation > u32::MAX.into() || seq == 0 {
            return Err("invalid sequence".into());
        }
        let previous = r.array()?;
        let aad = &bytes[..bytes.len() - r.0.len()];
        let n = r.count(320)?;
        let cipher = r.take(n)?;
        let auth = r.take(16)?;
        let raw = &bytes[..bytes.len() - r.0.len()];
        if raw.len() > 320 || n < 28 {
            return Err("invalid record length".into());
        }
        let hash = Sha256::digest(raw)[..16].try_into().unwrap();
        Ok(Self {
            raw,
            tag,
            cursor: Cursor {
                generation,
                seq,
                hash,
            },
            previous,
            aad,
            cipher,
            auth,
        })
    }
    pub fn verify<'b>(&self, key: &VerifyingKey, plain: &'b [u8]) -> Result<&'b [u8], String> {
        let (body, sig) = plain.split_at(plain.len().checked_sub(64).ok_or("no signature")?);
        key.verify_strict(
            &message(self.aad, body),
            &Signature::from_slice(sig).map_err(|_| "invalid signature")?,
        )
        .map_err(|_| "bad signature")?;
        Ok(body)
    }
}
pub(super) struct Certificate {
    pub generation: u64,
    pub day: VerifyingKey,
    pub plan: [u8; 8],
    pub end: u64,
}
impl Certificate {
    pub fn verify(raw: &[u8], link: &Link, now: u64) -> Result<Self, String> {
        let mut r = Reader(raw);
        r.check(b"PMTC\x01")?;
        r.check(link.root.as_bytes())?;
        let day = VerifyingKey::from_bytes(&r.array()?).map_err(|_| "invalid day key")?;
        let generation = u32::from_be_bytes(r.array()?) as u64;
        r.take(4)?;
        let plan = r.array()?;
        let start = u32::from_be_bytes(r.array()?) as u64;
        let end = u32::from_be_bytes(r.array()?) as u64;
        let sig = Signature::from_bytes(&r.array()?);
        r.end()?;
        if !link.delegated
            || generation == 0
            || day.is_weak()
            || start >= end
            || end - start > 172800
            || now + 300 < start
            || now > end + 300
            || start > link.end
        {
            return Err("invalid day certificate".into());
        }
        link.root
            .verify_strict(&raw[..93], &sig)
            .map_err(|_| "invalid day certificate")?;
        Ok(Self {
            generation,
            day,
            plan,
            end,
        })
    }
}
