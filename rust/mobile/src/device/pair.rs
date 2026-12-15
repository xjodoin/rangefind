//! Pairing uses a short-lived X25519 key and a proof of possession of the
//! responding device's long-term key. Only pairConfirm sends an enrolment ack.
use super::*;
use hmac::{Hmac, Mac};

const OFFER: &[u8] = b"PMP1\x01\x01";
const REPLY: &[u8] = b"PMP1\x01\x02";
const ACK: &[u8] = b"PMP1\x01\x03";

pub(super) struct Offer {
    id: [u8; 16],
    public: Key,
    epoch: [u8; 8],
    expires: u32,
    label: String,
}
impl Offer {
    pub(super) fn parse(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader(bytes);
        r.expect(OFFER)?;
        let offer = Self {
            id: r.array()?,
            public: r.array()?,
            epoch: r.array()?,
            expires: r.var()?,
            label: r.string(32)?,
        };
        let count = r.var()?;
        if count > 3 {
            return Err("Too many pairing addresses".into());
        }
        for _ in 0..count {
            r.string(96)?;
        }
        r.finish()?;
        Ok(offer)
    }
    fn topic(&self) -> String {
        let mut ikm = self.id.to_vec();
        ikm.extend(self.public);
        let tag = derive::<8>(&ikm, b"wayfind-pair-v1/tag");
        format!(
            "/rangefind/pulsemesh/1/t/{}/{}",
            hex::encode(self.epoch),
            hex::encode(*tag)
        )
    }
    fn proof(
        &self,
        private: &StaticSecret,
        peer: Key,
        device: &Key,
        time: u32,
    ) -> Result<Hmac<Sha256>, String> {
        let dh = shared(private, peer)?;
        let k = derive::<32>(dh.as_bytes(), b"wayfind-pair-v1/key");
        let mut mac = Hmac::<Sha256>::new_from_slice(&*k).unwrap();
        mac.update(b"wayfind-pair-v1/pop");
        mac.update(&self.id);
        mac.update(&self.public);
        mac.update(device);
        let mut stamp = vec![];
        put_var(&mut stamp, time);
        mac.update(&stamp);
        Ok(mac)
    }
    fn frame(&self, kind: &[u8], body: &[u8], recipient: Key) -> Result<Vec<u8>, String> {
        let mut bytes = kind.to_vec();
        bytes.extend(self.id);
        bytes.extend(seal::seal(body, &[recipient])?);
        Ok(bytes)
    }
    fn reply(&self, key: &StaticSecret, name: &str, time: u32) -> Result<Vec<u8>, String> {
        let device = PublicKey::from(key).to_bytes();
        let proof = self
            .proof(key, self.public, &device, time)?
            .finalize()
            .into_bytes();
        let mut body = vec![];
        put_bytes(&mut body, &card(&device, name));
        put_var(&mut body, time);
        body.extend(proof);
        self.frame(REPLY, &body, self.public)
    }
}

enum Role {
    Operator {
        private: StaticSecret,
        candidates: Vec<(Key, Value)>,
    },
    Phone {
        ack: Option<Value>,
        started: u32,
        last: u32,
    },
}
pub(super) struct Session {
    offer: Offer,
    role: Role,
    topic: String,
    pending: Option<Vec<u8>>,
}
impl Session {
    fn new(offer: Offer, role: Role, pending: Option<Vec<u8>>) -> Self {
        Self {
            topic: offer.topic(),
            offer,
            role,
            pending,
        }
    }
    fn active(&self) -> bool {
        now() <= self.offer.expires
    }
}

impl Device {
    pub fn configure(&mut self, epoch: &str, bootstrap: &str) {
        let prefix = epoch
            .get(..16)
            .and_then(|s| hex::decode(s).ok())
            .and_then(|b| b.try_into().ok());
        if self.epoch != prefix {
            self.pairing = None;
        }
        self.epoch = prefix;
        self.bootstrap = bootstrap.to_owned();
    }
    pub fn publishing(&self) -> Vec<String> {
        self.pairing
            .iter()
            .filter(|s| s.active() && matches!(s.role, Role::Operator { .. }))
            .map(|s| s.topic.clone())
            .collect()
    }
    pub fn topics(&self) -> Vec<String> {
        self.pairing
            .iter()
            .filter(|s| s.active())
            .map(|s| s.topic.clone())
            .collect()
    }
    pub fn drain(&mut self) -> Vec<(String, Vec<u8>)> {
        let Some(s) = &mut self.pairing else {
            return vec![];
        };
        if !s.active() {
            self.pairing = None;
            return vec![];
        }
        if let Role::Phone {
            ack: None,
            started,
            last,
        } = &mut s.role
        {
            let time = now();
            if time.saturating_sub(*last) >= 4 && time.saturating_sub(*started) <= 120 {
                if let Some(key) = &self.key {
                    s.pending = s.offer.reply(key, &self.name, time).ok();
                }
                *last = time;
            }
        }
        s.pending
            .take()
            .map(|b| vec![(s.topic.clone(), b)])
            .unwrap_or_default()
    }
    pub fn receive(&mut self, topic: &str, bytes: &[u8]) -> Result<(), String> {
        let Some(s) = &mut self.pairing else {
            return Ok(());
        };
        if s.topic != topic
            || !s.active()
            || bytes.len() > 512
            || bytes.get(6..22) != Some(&s.offer.id)
        {
            return Ok(());
        }
        let time = now();
        match &mut s.role {
            Role::Operator {
                private,
                candidates,
            } if bytes.starts_with(REPLY) && candidates.len() < 16 => {
                let inner = seal::open(&bytes[22..], private).map_err(|(_, e)| e)?;
                let mut r = Reader(&inner);
                let (public, label) = read_card(r.field(70)?)?;
                let timestamp = r.var()?;
                if timestamp.abs_diff(time) > 120 {
                    return Err("Stale pairing reply".into());
                }
                let proof = r.take(32)?;
                r.finish()?;
                s.offer
                    .proof(private, public, &public, timestamp)?
                    .verify_slice(proof)
                    .map_err(|_| "Invalid pairing proof")?;
                if !candidates.iter().any(|(p, _)| p == &public) {
                    candidates.push((public,json!({"publicKeyHex":hex::encode(public),"name":label,"fingerprint":hex::encode(fingerprint(&public))})));
                }
            }
            Role::Phone { ack, .. } if bytes.starts_with(ACK) && ack.is_none() => {
                let key = self.key.as_ref().ok_or("no-identity")?;
                let inner = seal::open(&bytes[22..], key).map_err(|(_, e)| e)?;
                let mut r = Reader(&inner);
                let label = r.string(32)?;
                let _enrolled = r.var()?;
                let fp: [u8; 4] = r.array()?;
                r.finish()?;
                if fp != fingerprint(PublicKey::from(key).as_bytes()) {
                    return Err("Wrong device fingerprint".into());
                }
                *ack = Some(json!({"label":label,"fingerprint":hex::encode(fp)}));
                s.pending = None;
            }
            _ => {}
        }
        Ok(())
    }
    pub(super) fn pair(&mut self, args: &Value) -> Result<Value, String> {
        let time = now();
        if self.pairing.as_ref().is_some_and(|s| !s.active()) {
            self.pairing = None;
        }
        match text(args, "action") {
            "pairOffer" => {
                let Some(epoch) = self.epoch else {
                    return Ok(json!({"offer":null,"error":"no-mesh"}));
                };
                let private = StaticSecret::random_from_rng(OsRng);
                let offer = Offer {
                    id: random(),
                    public: PublicKey::from(&private).to_bytes(),
                    epoch,
                    expires: time.saturating_add(900),
                    label: name(text(args, "label")),
                };
                let mut b = OFFER.to_vec();
                b.extend(offer.id);
                b.extend(offer.public);
                b.extend(epoch);
                put_var(&mut b, offer.expires);
                put_bytes(&mut b, offer.label.as_bytes());
                if !self.bootstrap.is_empty() && self.bootstrap.len() <= 96 {
                    b.push(1);
                    put_bytes(&mut b, self.bootstrap.as_bytes());
                } else {
                    b.push(0);
                }
                let url = format!("wayfind://pair#{}", B64.encode(b));
                let mut result = qr(&url);
                result["url"] = json!(url);
                result["role"] = json!("offer");
                result["notAfter"] = json!(offer.expires);
                self.pairing = Some(Session::new(
                    offer,
                    Role::Operator {
                        private,
                        candidates: vec![],
                    },
                    None,
                ));
                Ok(result)
            }
            "pairScan" => {
                let Some(key) = self.key.as_ref() else {
                    return Ok(json!({"role":"reply","error":"no-identity"}));
                };
                let Some(epoch) = self.epoch else {
                    return Ok(json!({"role":"reply","error":"no-mesh"}));
                };
                let Ok(offer) = decode(fragment(text(args, "link"))).and_then(|b| Offer::parse(&b))
                else {
                    return Ok(json!({"role":"reply","error":"not-an-offer"}));
                };
                if offer.epoch != epoch {
                    return Ok(json!({"role":"reply","error":"wrong-epoch"}));
                }
                if offer.expires < time || offer.expires > time.saturating_add(1020) {
                    return Ok(json!({"role":"reply","error":"invalid-expiry"}));
                }
                let reply = offer.reply(key, &self.name, time)?;
                self.pairing = Some(Session::new(
                    offer,
                    Role::Phone {
                        ack: None,
                        started: time,
                        last: time,
                    },
                    Some(reply),
                ));
                Ok(
                    json!({"role":"reply","fingerprint":hex::encode(fingerprint(PublicKey::from(key).as_bytes()))}),
                )
            }
            "pairPoll" => Ok(match &self.pairing {
                Some(Session {
                    role: Role::Operator { candidates, .. },
                    ..
                }) => json!({"candidates":candidates.iter().map(|(_,v)|v).collect::<Vec<_>>()}),
                _ => json!({"candidates":[]}),
            }),
            "pairConfirm" => {
                let Some(Session {
                    offer,
                    role: Role::Operator { candidates, .. },
                    pending,
                    ..
                }) = &mut self.pairing
                else {
                    return Ok(json!({"enrolled":null,"error":"no-pairing"}));
                };
                let Some((key, candidate)) = candidates
                    .iter()
                    .find(|(_, v)| v["publicKeyHex"] == text(args, "publicKeyHex"))
                else {
                    return Ok(json!({"enrolled":null,"error":"unknown-candidate"}));
                };
                let label = name(text(args, "name"));
                let mut body = vec![];
                put_bytes(
                    &mut body,
                    if label.is_empty() {
                        offer.label.as_bytes()
                    } else {
                        label.as_bytes()
                    },
                );
                put_var(&mut body, time);
                body.extend(fingerprint(key));
                *pending = Some(offer.frame(ACK, &body, *key)?);
                Ok(json!({"enrolled":candidate}))
            }
            "pairAwait" => Ok(match &self.pairing {
                Some(Session {
                    role: Role::Phone { ack, .. },
                    ..
                }) => json!({"ack":ack}),
                _ => json!({"ack":null}),
            }),
            "pairStop" => {
                self.pairing = None;
                Ok(json!({"stopped":true}))
            }
            _ => Err("Unknown pairing operation".into()),
        }
    }
}
