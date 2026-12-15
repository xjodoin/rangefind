//! PMK1 and PMJ1. Signatures cover the original wire bytes, never a
//! reserialization of a decoded document. Only a verified award can publish.
use super::*;
use ed25519_dalek::{Signature, SigningKey, VerifyingKey};

const BAD_SIGNATURE: &str = "the issuer signature does not verify";
const BAD_TICKET: &str =
    "This ticket cannot be read by this version. Ask the dispatcher for a fresh one.";
const SEALED:&str="This job is sealed for a specific device. If it is not this one, ask the dispatcher to enrol this device and send the job again.";

fn verify(raw: &[u8], domain: &[u8], signer: &Key) -> bool {
    let Some(split) = raw.len().checked_sub(64) else {
        return false;
    };
    let (message, sig) = raw.split_at(split);
    let Ok(key) = VerifyingKey::from_bytes(signer) else {
        return false;
    };
    let preimage = Zeroizing::new([domain, message].concat());
    key.verify_strict(&preimage, &Signature::from_bytes(sig.try_into().unwrap()))
        .is_ok()
}
fn travel(v: u8) -> Result<Option<&'static str>, String> {
    match v {
        0 => Ok(None),
        1 => Ok(Some("car")),
        2 => Ok(Some("bike")),
        3 => Ok(Some("foot")),
        _ => Err("Invalid travel mode".into()),
    }
}
impl Reader<'_> {
    fn mode(&mut self) -> Result<u8, String> {
        let v = self.byte()?;
        if !(1..=2).contains(&v) {
            return Err("Invalid mode".into());
        }
        Ok(v)
    }
    fn coordinate(&mut self, scale: f64, bound: f64) -> Result<f64, String> {
        let n = self.var()?;
        let c = ((n >> 1) as i32 ^ -((n & 1) as i32)) as f64 / scale;
        if c.abs() > bound {
            return Err("Invalid coordinates".into());
        }
        Ok(c)
    }
    fn optional(&mut self, present: bool, max: usize) -> Result<Option<String>, String> {
        if !present {
            return Ok(None);
        }
        let label = self.string(max)?;
        if label.is_empty() {
            return Err("Missing optional field".into());
        }
        Ok(Some(label))
    }
    fn addresses(&mut self) -> Result<(), String> {
        let count = self.var()?;
        if !(1..=3).contains(&count) {
            return Err("Invalid bootstrap count".into());
        }
        for _ in 0..count {
            let addr = self.string(96)?;
            if !addr.starts_with('/') || addr.contains(char::is_whitespace) {
                return Err("Invalid bootstrap address".into());
            }
        }
        Ok(())
    }
    fn flags(&mut self, mask: u8) -> Result<u8, String> {
        let flags = self.byte()?;
        if flags & !mask != 0 {
            return Err("Reserved bits set".into());
        }
        Ok(flags)
    }
    fn stop(&mut self, index: u32) -> Result<Value, String> {
        let lat = self.coordinate(1e7, 90.)?;
        let lon = self.coordinate(1e7, 180.)?;
        let _planned = self.var()?;
        let label = self.string(48)?;
        let flags = self.flags(15)?;
        let order = self.optional(flags & 1 != 0, 24)?;
        let parcels = (flags & 2 != 0).then(|| self.var()).transpose()?;
        let instructions = self.optional(flags & 4 != 0, 64)?;
        let contact = self.optional(flags & 8 != 0, 24)?;
        Ok(
            json!({"index":index,"lat":lat,"lon":lon,"label":label,"orderRef":order,
          "parcels":parcels,"instructions":instructions,"contact":contact}),
        )
    }
}
struct Certificate<'a> {
    raw: &'a [u8],
    day_key: Key,
    plan: [u8; 8],
    start: u32,
    end: u32,
}
impl<'a> Certificate<'a> {
    fn parse(raw: &'a [u8], issuer: &Key) -> Result<Self, String> {
        let mut r = Reader(raw);
        r.expect(b"PMTC\x01")?;
        r.expect(issuer)?;
        let day_key = r.array()?;
        if u32::from_be_bytes(r.array()?) == 0 {
            return Err("Invalid certificate generation".into());
        }
        let _day = r.take(4)?;
        let plan = r.array()?;
        let start = u32::from_be_bytes(r.array()?);
        let end = u32::from_be_bytes(r.array()?);
        r.take(64)?;
        r.finish()?;
        Ok(Self {
            raw,
            day_key,
            plan,
            start,
            end,
        })
    }
}
struct Ticket<'a> {
    raw: &'a [u8],
    issuer: Key,
    epoch: [u8; 8],
    expires: u32,
    mode: u8,
    plan: &'a [u8],
    plan_ref: [u8; 8],
    id: [u8; 16],
    seed: Option<&'a Key>,
    secret: Option<&'a Key>,
    cert: Option<Certificate<'a>>,
    travel: Option<&'static str>,
    stops: Vec<Value>,
}
impl<'a> Ticket<'a> {
    fn parse(raw: &'a [u8]) -> Result<Self, String> {
        let mut r = Reader(raw);
        r.expect(b"PMK1\x02")?;
        let flags = r.flags(7)?;
        let mode = r.mode()?;
        let epoch = r.array()?;
        let expires = u32::from_be_bytes(r.array()?);
        let issuer = r.array()?;
        let plan = r.field(raw.len())?;
        let (seed, secret) = if flags & 1 != 0 {
            (
                Some(r.take(32)?.try_into().unwrap()),
                Some(r.take(32)?.try_into().unwrap()),
            )
        } else {
            (None, None)
        };
        if flags & 2 != 0 {
            r.addresses()?;
        }
        let cert = if flags & 4 != 0 {
            if seed.is_none() {
                return Err("Missing route-day seed".into());
            }
            Some(Certificate::parse(r.take(157)?, &issuer)?)
        } else {
            None
        };
        r.take(64)?;
        r.finish()?;
        let mut p = Reader(plan);
        p.expect(b"PMP1\x01")?;
        let travel = travel(p.byte()?)?;
        let _dwell = p.var()?;
        let count = p.var()?;
        if count as usize > p.0.len() / 5 {
            return Err("Impossible stop count".into());
        }
        let stops = (1..=count).map(|i| p.stop(i)).collect::<Result<_, _>>()?;
        p.finish()?;
        let plan_ref = Sha256::new()
            .chain_update(b"pulsemesh/plan/1")
            .chain_update(plan)
            .finalize()[..8]
            .try_into()
            .unwrap();
        let id = Sha256::new()
            .chain_update(b"pulsemesh/job/1")
            .chain_update(epoch)
            .chain_update(expires.to_be_bytes())
            .chain_update(issuer)
            .chain_update(plan)
            .finalize()[..16]
            .try_into()
            .unwrap();
        Ok(Self {
            raw,
            issuer,
            epoch,
            expires,
            mode,
            plan,
            plan_ref,
            id,
            seed,
            secret,
            cert,
            travel,
            stops,
        })
    }
    fn validate(&self, epoch: &str, time: u32) -> Result<(), (&'static str, &'static str)> {
        if !verify(self.raw, b"pulsemesh/ticket/1", &self.issuer) {
            return Err(("", BAD_SIGNATURE));
        }
        if time > self.expires {
            return Err(("", "the ticket has expired"));
        }
        if !epoch.is_empty()
            && !epoch
                .get(..16)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(&hex::encode(self.epoch)))
        {
            return Err((
                "ticket-graph-epoch",
                "the ticket is bound to a different graph epoch",
            ));
        }
        let Some(seed) = self.seed else {
            return Err(("", "this is an offer, not a publish capability"));
        };
        if let Some(cert) = &self.cert {
            if self.plan_ref != cert.plan {
                return Err((
                    "ticket-day-plan-mismatch",
                    "the day certificate is scoped to a different route plan",
                ));
            }
            if cert.end <= cert.start {
                return Err(("cert-empty-window", "the day certificate's window is empty"));
            }
            if cert.end - cert.start > 172800 {
                return Err((
                    "cert-window-too-long",
                    "the day certificate is valid for more than 48 hours",
                ));
            }
            if !verify(cert.raw, b"", &self.issuer) {
                return Err((
                    "cert-bad-signature",
                    "the day certificate's signature does not verify against the route root",
                ));
            }
            if time.saturating_add(300) < cert.start {
                return Err(("cert-not-yet-valid", "the day certificate is not valid yet"));
            }
            if time.saturating_sub(300) > cert.end {
                return Err(("cert-expired", "the day certificate has expired"));
            }
            if cert.start > self.expires {
                return Err((
                    "cert-after-link-expiry",
                    "the day certificate begins after the ticket expires",
                ));
            }
            if cert.end > self.expires {
                return Err((
                    "cert-outlives-link",
                    "the ticket expires before the day it carries is over",
                ));
            }
            if SigningKey::from_bytes(seed).verifying_key().to_bytes() != cert.day_key {
                return Err((
                    "ticket-day-seed-mismatch",
                    "the seed in this ticket is not the day key its certificate vouches for",
                ));
            }
        } else if self.secret != Some(&*derive::<32>(seed, b"pulsemesh/thread/capability/1")) {
            return Err((
                "",
                "the ticket's thread secret does not belong to its publishing seed",
            ));
        }
        Ok(())
    }
    fn summary(&self, epoch: &str) -> Value {
        let verdict = self.validate(epoch, now());
        let (code, reason) = verdict.err().unwrap_or_default();
        let mismatch = code == "ticket-graph-epoch";
        json!({"jobIdHex":hex::encode(self.id),"stops":self.stops,"mode":self.mode,"travelModeName":self.travel,
            "notAfter":self.expires,"issuerHex":hex::encode(self.issuer),"seedPresent":self.seed.is_some(),"ok":verdict.is_ok(),
            "reason":(!reason.is_empty()).then_some(reason),"code":(!code.is_empty()).then_some(code),
            "wantedEpoch":mismatch.then(||hex::encode(self.epoch)),"loadedEpoch":mismatch.then(||epoch.get(..16).unwrap_or(epoch).to_ascii_lowercase())})
    }
    fn offer_checks(&self, args: &Value) -> Vec<Value> {
        args["offers"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(index, v)| {
                let raw = fragment(v.as_str().unwrap_or(""));
                let check = if raw.is_empty() {
                    Err("this bid is empty".into())
                } else {
                    decode(raw).and_then(|bytes| Offer::parse(&bytes, raw)?.matches(self))
                };
                json!({"index":index,"ok":check.is_ok(),"reason":check.err()})
            })
            .collect()
    }
    fn accept(&self, job: Value, source: &str, base: &str) -> Value {
        if job["ok"] != true {
            return json!({"lastAction":{"emitted":false,"reason":job["reason"],"code":job["code"]}});
        }
        let (Some(seed), Some(secret)) = (self.seed, self.secret) else {
            return reject("Missing seed", "unreadable");
        };
        let root = if self.cert.is_some() {
            self.issuer
        } else {
            SigningKey::from_bytes(seed).verifying_key().to_bytes()
        };
        let mut link = vec![1, self.cert.is_some() as u8];
        link.extend(secret);
        link.extend(root);
        link.extend(self.epoch);
        link.extend(self.expires.to_be_bytes());
        let encoded = B64.encode(link);
        let base = if base.is_empty() {
            "https://rangefind.dev/t"
        } else {
            base
        };
        // The caller consumes _private before constructing a host response.
        json!({"job":job,"ticket":source,"customerUrl":format!("{base}#{encoded}"),
            "lastAction":{"emitted":true,"reason":null},
            "_private":{"seed":B64.encode(seed),"plan":B64.encode(self.plan),"link":encoded,
              "certificate":self.cert.as_ref().map(|c|B64.encode(c.raw))}})
    }
}

struct Offer {
    issuer: Key,
    epoch: [u8; 8],
    plan: [u8; 8],
    id: [u8; 16],
    expires: u32,
    summary: Value,
}
impl Offer {
    fn parse(raw: &[u8], fragment: &str) -> Result<Self, String> {
        let mut r = Reader(raw);
        r.expect(b"PMJ1\x01")?;
        let mode = r.mode()?;
        let travel = travel(r.byte()?)?;
        let epoch = r.array()?;
        let expires = u32::from_be_bytes(r.array()?);
        let id = r.array()?;
        let plan = r.array()?;
        let count = r.var()?;
        let lat = r.coordinate(100., 90.)?;
        let lon = r.coordinate(100., 180.)?;
        let spread = r.byte()?;
        let max = [Some(1000), Some(3000), Some(10000), Some(30000), None]
            .get(spread as usize)
            .copied()
            .ok_or("Unknown spread")?;
        let meters = r.var()?;
        let flags = r.flags(3)?;
        let (pay, currency) = if flags & 1 != 0 {
            (
                Some(r.var()?),
                Some(std::str::from_utf8(r.take(3)?).map_err(|_| "Invalid currency")?),
            )
        } else {
            (None, None)
        };
        let label = r.optional(flags & 2 != 0, 48)?;
        let issuer = r.array()?;
        r.take(64)?;
        r.finish()?;
        let reason = if !verify(raw, b"pulsemesh/offer/1", &issuer) {
            Some(BAD_SIGNATURE)
        } else if now() > expires {
            Some("the offer has expired")
        } else {
            None
        };
        let summary = json!({"offer":fragment,"jobIdHex":hex::encode(id),"planRefHex":hex::encode(plan),
            "stopCount":count,"travelModeName":travel,"mode":mode,"centroidLat":lat,"centroidLon":lon,
            "gridDegrees":0.01,"spread":spread,"spreadMaxMeters":max,"totalMeters":meters,"payMinor":pay,
            "currency":currency,"label":label,"notAfter":expires,"issuerHex":hex::encode(issuer),"ok":reason.is_none(),"reason":reason});
        Ok(Self {
            issuer,
            epoch,
            plan,
            id,
            expires,
            summary,
        })
    }
    fn matches(&self, t: &Ticket<'_>) -> Result<(), String> {
        let reason = if self.issuer != t.issuer {
            "the award was issued by a different issuer than the offer"
        } else if self.epoch != t.epoch {
            "the award is bound to a different graph epoch than the offer"
        } else if self.plan != t.plan_ref {
            "the awarded plan is not the plan the offer committed to (planRef)"
        } else if self.expires < t.expires {
            "the award runs later than the offer advertised (notAfter)"
        } else if self.id != t.id {
            "the award is a different job from the one offered (jobId)"
        } else {
            return Ok(());
        };
        Err(reason.into())
    }
}
fn seed_card(bytes: &[u8]) -> Result<(), String> {
    let mut r = Reader(bytes);
    r.expect(b"PMH1\x01")?;
    let flags = r.flags(1)?;
    r.addresses()?;
    r.optional(flags != 0, 32)?;
    r.finish()
}
fn classify(raw: &[u8]) -> Value {
    let (kind, ok, message) = match raw.get(..4) {
        Some(b"PME1") => ("ticket", seal::header(raw).is_ok(), BAD_TICKET),
        Some(b"PMK1") => ("ticket", Ticket::parse(raw).is_ok(), BAD_TICKET),
        Some(b"PMJ1") => (
            "offer",
            Offer::parse(raw, "").is_ok(),
            "This job offer cannot be read by this version.",
        ),
        Some(b"PMP1") => (
            "pair",
            pair::Offer::parse(raw).is_ok(),
            "That is part of a pairing already in progress.",
        ),
        Some(b"PMH1") => (
            "seed",
            seed_card(raw).is_ok(),
            "This seed card cannot be read by this version.",
        ),
        Some(b"PMV1") => {
            let card = read_card(raw);
            return json!({"kind":"device","sealed":false,"unreadable":card.is_err(),"reason":card.as_ref().err(),
                "device":card.as_ref().ok().map(|(k,n)|identity(k,n))});
        }
        _ if raw.len() == 78 => (
            "link",
            raw[0] == 1 && raw[1] <= 1,
            "This follow link cannot be read by this version.",
        ),
        _ => return json!({"kind":null,"reason":null,"sealed":false,"unreadable":false}),
    };
    let sealed = raw.starts_with(b"PME1");
    let reason = if !ok {
        Some(message)
    } else if sealed {
        Some(SEALED)
    } else {
        None
    };
    json!({"kind":kind,"sealed":sealed,"reason":reason,"unreadable":!ok})
}
fn reject(error: &str, code: &str) -> Value {
    json!({"lastAction":{"emitted":false,"reason":error,"code":code}})
}
impl Device {
    pub fn ticket(&mut self, args: &Value, epoch: &str) -> Result<Value, String> {
        let action = text(args, "action");
        if action == "ticketQr" {
            let ticket = fragment(text(args, "ticket"));
            return Ok(if ticket.is_empty() {
                json!({"size":0,"rows":[]})
            } else {
                qr(&format!("wayfind://ticket#{ticket}"))
            });
        }
        let encoded = fragment(text(args, "link"));
        if action == "classify" && encoded.is_empty() {
            return Ok(json!({"kind":null,"reason":null}));
        }
        if action != "acceptJob" {
            let raw = Zeroizing::new(decode(encoded).unwrap_or_default());
            if action == "describeOffer" && raw.starts_with(b"PMJ1") {
                return Ok(match Offer::parse(&raw, encoded) {
                    Ok(offer) => json!({"kind":"offer","offer":offer.summary,"error":null}),
                    Err(e) => json!({"kind":"offer","offer":null,"error":e}),
                });
            }
            let artifact = classify(&raw);
            match action {
                "classify" => return Ok(artifact),
                "describeOffer" => {
                    return Ok(
                        json!({"offer":null,"kind":artifact["kind"],"error":artifact["reason"]}),
                    )
                }
                "describeJob" if artifact["kind"] != "ticket" => {
                    return Ok(
                        json!({"job":null,"kind":artifact["kind"],"error":artifact["reason"],"code":null}),
                    )
                }
                "describeJob" => {}
                _ => return Err("Unknown ticket action".into()),
            }
        }
        let fail = |code: &str, error: &str| {
            if action == "acceptJob" {
                reject(error, code)
            } else {
                json!({"job":null,"kind":"ticket","error":error,"code":code})
            }
        };
        let inner = match self.opened(encoded) {
            Ok(inner) => inner,
            Err((c, e)) => return Ok(fail(c, e)),
        };
        let ticket = match Ticket::parse(&inner) {
            Ok(t) => t,
            Err(e) => return Ok(fail(UNREADABLE, &e)),
        };
        let job = ticket.summary(epoch);
        if action == "acceptJob" {
            if epoch.is_empty() {
                return Ok(reject("no-mesh", "no-mesh"));
            }
            return Ok(ticket.accept(job, encoded, text(args, "baseUrl")));
        }
        Ok(
            json!({"kind":"ticket","sealed":true,"job":job,"offerChecks":ticket.offer_checks(args),"error":null,"code":null}),
        )
    }
}
