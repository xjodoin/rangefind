//! Wayfind device credentials. The host persists only the minted X25519 key
//! and the original encrypted ticket. Decoded capabilities stay in Rust.
mod pair;
mod seal;
mod ticket;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use hkdf::Hkdf;
use qrcode::{Color, QrCode};
use rand::{rngs::OsRng, RngCore};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

type Key = [u8; 32];
const UNREADABLE: &str = "unreadable";
#[derive(Default)]
pub struct Device {
    key: Option<StaticSecret>,
    name: String,
    epoch: Option<[u8; 8]>,
    bootstrap: String,
    pairing: Option<pair::Session>,
}

fn now() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .try_into()
        .unwrap_or(u32::MAX)
}
fn decode(text: &str) -> Result<Vec<u8>, String> {
    B64.decode(text.trim().trim_end_matches('='))
        .map_err(|_| "Invalid base64url".into())
}
fn text<'a>(args: &'a Value, key: &str) -> &'a str {
    args[key].as_str().unwrap_or("").trim()
}
fn fragment(raw: &str) -> &str {
    raw.rsplit('#').next().unwrap_or("").trim()
}
fn name(raw: &str) -> String {
    let mut n = raw.len().min(32);
    while !raw.is_char_boundary(n) {
        n -= 1;
    }
    raw[..n].trim().into()
}
fn fingerprint(public: &Key) -> [u8; 4] {
    Sha256::digest(public)[..4].try_into().unwrap()
}
fn identity(public: &Key, label: &str) -> Value {
    json!({"publicKey":B64.encode(public),"fingerprint":hex::encode(fingerprint(public)),"name":label})
}
fn card(public: &Key, label: &str) -> Vec<u8> {
    let mut bytes = b"PMV1\x01".to_vec();
    bytes.extend(public);
    put_bytes(&mut bytes, label.as_bytes());
    bytes
}
fn read_card(bytes: &[u8]) -> Result<(Key, String), String> {
    let mut r = Reader(bytes);
    r.expect(b"PMV1\x01")?;
    let key = r.array()?;
    let label = r.string(32)?;
    r.finish()?;
    Ok((key, label))
}
fn random<const N: usize>() -> [u8; N] {
    let mut out = [0; N];
    OsRng.fill_bytes(&mut out);
    out
}
fn derive<const N: usize>(ikm: &[u8], info: &[u8]) -> Zeroizing<[u8; N]> {
    let mut key = Zeroizing::new([0; N]);
    Hkdf::<Sha256>::new(None, ikm)
        .expand(info, &mut *key)
        .expect("HKDF fixed output length");
    key
}
fn shared(private: &StaticSecret, public: Key) -> Result<x25519_dalek::SharedSecret, String> {
    let secret = private.diffie_hellman(&PublicKey::from(public));
    if !secret.was_contributory() {
        return Err("Invalid recipient public key".into());
    }
    Ok(secret)
}

fn qr(url: &str) -> Value {
    // Match the driver's version-25 limit and MSB-first hexadecimal row format.
    let Some(code) = (url.len() <= 2048)
        .then(|| QrCode::new(url.as_bytes()).ok())
        .flatten()
        .filter(|q| q.width() <= 117)
    else {
        return json!({"size":0,"rows":[],"tooBig":true});
    };
    let size = code.width();
    let mut rows = Vec::with_capacity(size);
    for y in 0..size {
        let mut row = String::new();
        for x in (0..size).step_by(4) {
            let mut v = 0;
            for col in x..x + 4 {
                v = (v << 1) | u32::from(col < size && code[(col, y)] == Color::Dark);
            }
            row.push(char::from_digit(v, 16).unwrap());
        }
        rows.push(row);
    }
    json!({"rows":rows,"size":size})
}

impl Device {
    pub fn call(&mut self, args: &Value) -> Result<Value, String> {
        let action = text(args, "action");
        match action {
            "load" => {
                // A supplied key is an existing identity. Never replace it
                // with a fresh identity on a decode or storage error.
                let minted = args["privateKey"].is_null();
                let key = if minted {
                    StaticSecret::random_from_rng(OsRng)
                } else {
                    let stored = Zeroizing::new(decode(text(args, "privateKey"))?);
                    let bytes = <Key>::try_from(stored.as_slice())
                        .map_err(|_| "Invalid stored device key")?;
                    StaticSecret::from(bytes)
                };
                self.name = name(text(args, "name"));
                let mut result = identity(PublicKey::from(&key).as_bytes(), &self.name);
                result["minted"] = json!(minted);
                result["privateKey"] = json!(minted.then(|| B64.encode(key.as_bytes())));
                self.key = Some(key);
                self.pairing = None;
                Ok(result)
            }
            "read" => {
                let bytes = decode(fragment(text(args, "link"))).unwrap_or_default();
                if !bytes.starts_with(b"PMV1") {
                    return Ok(json!({"device":null,"error":null}));
                }
                Ok(match read_card(&bytes) {
                    Ok((key, label)) => json!({"device":identity(&key,&label),"error":null}),
                    Err(e) => json!({"device":null,"error":e}),
                })
            }
            "reseal" => Ok(self.reseal(args)),
            a if a.starts_with("pair") => self.pair(args),
            _ => {
                let Some(key) = self.key.as_ref() else {
                    return match action {
                        "name" => Err("This device has no identity yet.".into()),
                        "card" => Ok(json!({"identity":null,"url":"","size":0,"rows":[]})),
                        _ => Ok(Value::Null),
                    };
                };
                if action == "name" {
                    self.name = name(text(args, "name"));
                }
                let public = PublicKey::from(key).to_bytes();
                let mut result = identity(&public, &self.name);
                if action == "card" {
                    let url = format!("wayfind://device#{}", B64.encode(card(&public, &self.name)));
                    result
                        .as_object_mut()
                        .unwrap()
                        .extend(qr(&url).as_object().unwrap().clone());
                    result["url"] = json!(url);
                }
                Ok(result)
            }
        }
    }
    fn opened(&self, encoded: &str) -> Result<Zeroizing<Vec<u8>>, (&'static str, &'static str)> {
        let raw = Zeroizing::new(decode(encoded).map_err(|_| (UNREADABLE, "not a capability"))?);
        if !raw.starts_with(b"PME1") {
            return Err(("unsealed", "this job arrived unsealed"));
        }
        let key = self
            .key
            .as_ref()
            .ok_or(("no-device-key", "this device has no identity yet"))?;
        seal::open(&raw, key)
    }
    fn reseal(&self, args: &Value) -> Value {
        let source = fragment(text(args, "ticket"));
        if source.is_empty() {
            return json!({"ticket":null,"error":"no-ticket","code":null});
        }
        let keys = args["recipients"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .take(17)
            .map(|k| {
                decode(k)?
                    .try_into()
                    .map_err(|_| "A device public key is 32 bytes.".to_string())
            })
            .collect::<Result<Vec<Key>, String>>();
        let keys = match keys {
            Ok(keys) if keys.is_empty() => {
                return json!({"ticket":null,"error":"no-recipient","code":"not-enrolled"})
            }
            Ok(keys) => keys,
            Err(e) => return json!({"ticket":null,"error":e,"code":null}),
        };
        let plain = match self.opened(source) {
            Ok(bytes) => bytes,
            Err((code, error)) => return json!({"ticket":null,"error":error,"code":code}),
        };
        match seal::seal(&plain, &keys) {
            Ok(bytes) => json!({"ticket":B64.encode(bytes),"error":null,"code":null}),
            Err(e) => json!({"ticket":null,"error":e,"code":null}),
        }
    }
}

// All field lengths use unsigned LEB128. Check the available slice before
// allocating, especially for network-delivered cards and QR fragments.
struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let bytes = self.0.get(..n).ok_or("Truncated record")?;
        self.0 = &self.0[n..];
        Ok(bytes)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        Ok(self.take(N)?.try_into().unwrap())
    }
    fn byte(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn expect(&mut self, b: &[u8]) -> Result<(), String> {
        if self.take(b.len())? != b {
            return Err("Unexpected record magic or version".into());
        }
        Ok(())
    }
    fn var(&mut self) -> Result<u32, String> {
        let mut value = 0;
        for shift in (0..=28).step_by(7) {
            let b = self.byte()?;
            if shift == 28 && b > 15 {
                break;
            }
            value |= u32::from(b & 127) << shift;
            if b < 128 {
                return Ok(value);
            }
        }
        Err("Invalid unsigned integer".into())
    }
    fn field(&mut self, max: usize) -> Result<&'a [u8], String> {
        let len = self.var()? as usize;
        if len > max {
            return Err("Field exceeds protocol length".into());
        }
        self.take(len)
    }
    fn string(&mut self, max: usize) -> Result<String, String> {
        String::from_utf8(self.field(max)?.to_vec()).map_err(|_| "Invalid UTF-8".into())
    }
    fn finish(self) -> Result<(), String> {
        if !self.0.is_empty() {
            return Err("Unexpected trailing data".into());
        }
        Ok(())
    }
}
fn put_var(out: &mut Vec<u8>, mut value: u32) {
    while value >= 128 {
        out.push((value as u8) | 128);
        value >>= 7;
    }
    out.push(value as u8);
}
fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_var(out, b.len() as u32);
    out.extend(b);
}

#[cfg(test)]
mod tests;
