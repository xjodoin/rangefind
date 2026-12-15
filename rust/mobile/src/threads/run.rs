use super::*;
use base64::engine::general_purpose::STANDARD;
use zeroize::Zeroizing;
type Point = (f64, f64);
fn point(v: &Value) -> Option<Point> {
    let (x, y) = (v["lat"].as_f64()?, v["lon"].as_f64()?);
    (x.abs() <= 90.0 && y.abs() <= 180.0).then_some((x, y))
}
fn snap(s: &Value) -> Option<(u64, u64, u16)> {
    let mut seg = s["segment"].as_str()?.split('/');
    let leaf = seg.next()?.parse::<u64>().ok()?;
    let poly = seg.next()?.parse::<u32>().ok()?;
    let dir = seg.next()?.parse::<u8>().ok()?;
    if dir > 1 || seg.next().is_some() || leaf >= 1 << 53 {
        return None;
    }
    let geom = 2 * u64::from(poly) + u64::from(dir);
    let ratio = (s["ratio"].as_f64()?.clamp(0., 1.) * 4095.).round() as u16;
    Some((leaf, geom, ratio.max(u16::from(leaf == 0 && geom == 0))))
}
fn distance((lat, lon): Point, (x, y): Point) -> f64 {
    let h = ((lat - x).to_radians() / 2.).sin().powi(2)
        + lat.to_radians().cos()
            * x.to_radians().cos()
            * ((lon - y).to_radians() / 2.).sin().powi(2);
    12_742_000. * h.sqrt().asin()
}
pub(super) struct Photo {
    index: usize,
    sealed: Vec<u8>,
    hash: [u8; 32],
    head: [u8; 32],
}
pub(super) struct Run {
    pub link: Link,
    pub cursor: Cursor,
    pub body: Body,
    pub until: u64,
    pub ticket: bool,
    pub catching_up: bool,
    key: SigningKey,
    cert: Option<Vec<u8>>,
    last_cert: u64,
    stops: Vec<Point>,
    left: u64,
    url: String,
    job: Option<String>,
    pub photos: Vec<Photo>,
}
impl Run {
    pub fn start(a: &Value, epoch: [u8; 32], now: u64) -> Result<Self, String> {
        let ticket = a["action"] == "acceptJob";
        let mut generation = 1;
        let mut cert = None;
        let mut plan = [0; 8];
        let mut job = None;
        let mut body = Body {
            state: 1,
            travel: travel(&a["travelMode"]),
            ..Default::default()
        };
        let (key, raw, until, stops) = if ticket {
            let private = &a["_private"];
            let seed = Zeroizing::new(decode(&private["seed"])?);
            let key = SigningKey::from_bytes(seed.as_slice().try_into().map_err(|_| "bad seed")?);
            let raw = decode(&private["link"])?;
            let bytes = decode(&private["plan"])?;
            plan.copy_from_slice(
                &Sha256::new()
                    .chain_update(b"pulsemesh/plan/1")
                    .chain_update(bytes)
                    .finalize()[..8],
            );
            if !private["certificate"].is_null() {
                cert = Some(decode(&private["certificate"])?)
            }
            let j = &a["job"];
            if j["ok"] != true {
                return Err("unverified ticket".into());
            }
            job = j["jobIdHex"].as_str().map(String::from);
            body.mode = match j["mode"].as_u64() {
                Some(1) => 1,
                Some(2) => 2,
                _ => return Err("bad ticket mode".into()),
            };
            let travel = travel(&j["travelModeName"]);
            if travel != 0 {
                body.travel = travel
            }
            let end = j["notAfter"].as_u64().ok_or("missing expiration")?;
            (key, raw, end.min(now + 86400), &j["stops"])
        } else {
            let key = SigningKey::generate(&mut rand::rngs::OsRng);
            let mut raw = vec![1, 0];
            raw.extend_from_slice(&*capability(key.as_bytes()));
            raw.extend(key.verifying_key().as_bytes());
            raw.extend(&epoch[..8]);
            let end = now
                + a["ttlSeconds"]
                    .as_u64()
                    .filter(|x| *x != 0)
                    .unwrap_or(10800)
                    .min(21600);
            raw.extend((end as u32).to_be_bytes());
            body.mode = if a["fine"] == false { 1 } else { 2 };
            (key, raw, end, &a["stops"])
        };
        let link = Link::new(&raw, epoch, now)?;
        let mut until = until.min(link.end);
        if let Some(c) = &cert {
            let checked = Certificate::verify(c, &link, now)?;
            if checked.day != key.verifying_key()
                || (checked.plan != [0; 8] && checked.plan != plan)
            {
                return Err("day key or plan mismatch".into());
            }
            generation = checked.generation;
            until = until.min(checked.end);
        } else if link.delegated
            || key.verifying_key() != link.root
            || *capability(key.as_bytes()) != raw[2..34]
        {
            return Err("ticket key mismatch".into());
        }
        if until < now {
            return Err("expired ticket".into());
        }
        let stops = stops
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| point(v).ok_or("bad stop"))
            .collect::<Result<Vec<_>, _>>()?;
        if stops.len() > 512 {
            return Err("too many stops".into());
        }
        body.plan = plan;
        body.outcomes = vec![0; stops.len()];
        let base = a["baseUrl"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("https://rangefind.dev/t")
            .split('#')
            .next()
            .unwrap();
        let url = format!("{}#{}", base, B64.encode(&raw));
        Ok(Self {
            link,
            body,
            key,
            until,
            cert,
            last_cert: 0,
            stops,
            left: 0,
            job,
            ticket,
            url,
            cursor: Cursor {
                generation,
                ..Default::default()
            },
            photos: Vec::new(),
            catching_up: ticket,
        })
    }
    pub fn status(&self) -> Value {
        json!({"publishing":true,"url":self.url,"seq":self.cursor.seq,"jobIdHex":self.job,"fromTicket":self.ticket,
        "outcomes":self.body.outcomes,"travelMode":self.body.travel})
    }
    fn emit(&mut self, mut body: Body, note: &str, now: u64) -> Result<Vec<Vec<u8>>, String> {
        if now > self.until {
            return Err("run-expired".into());
        }
        body.time = now;
        let mut records = vec![];
        let mut cursor = self.cursor.clone();
        if let Some(c) = self.cert.as_ref().filter(|_| self.last_cert + 60 <= now) {
            records.push(self.link.encode(&cursor, now, c.clone(), None)?);
            cursor.seq += 1;
        }
        let data = self
            .link
            .encode(&cursor, now, body.encode(note)?, Some(&self.key))?;
        cursor.seq += 1;
        cursor.hash.copy_from_slice(&Sha256::digest(&data)[..16]);
        if !records.is_empty() {
            self.last_cert = now
        }
        records.push(data);
        self.cursor = cursor;
        self.body = body;
        self.catching_up = false;
        Ok(records)
    }
    pub fn finish(&mut self, args: &Value, now: u64) -> Result<Vec<Vec<u8>>, String> {
        let mut body = self.body.clone();
        body.position = None;
        body.speed = 0;
        body.state = if args["canceled"] == true { 5 } else { 4 };
        let note = args["note"].as_str().unwrap_or_default();
        self.emit(body.clone(), note, now)
            .or_else(|_| self.emit(body, "", now))
    }
    pub fn fix(&mut self, args: &Value, now: u64) -> Result<(Vec<Vec<u8>>, bool), String> {
        let here = point(args).ok_or("bad location")?;
        let speed = args["speedMps"].as_f64().unwrap_or(0.).max(0.);
        let near = self
            .stops
            .iter()
            .enumerate()
            .map(|(i, p)| (i + 1, distance(*p, here)))
            .filter(|(_, d)| *d <= 40.)
            .min_by(|a, b| a.1.total_cmp(&b.1));
        let mut body = self.body.clone();
        if let Some((idx, _)) = near.filter(|_| speed < 0.5) {
            body.index = body.index.max(idx);
            body.state = 3;
        } else {
            if body.state == 3 {
                self.left = now
            }
            body.state = 2;
        }
        let contribute = near.is_none() && now >= self.left + 10;
        if self.body.state == body.state && now < body.time + if body.mode == 1 { 60 } else { 5 } {
            return Ok((vec![], contribute));
        }
        body.position = if body.mode == 2 {
            snap(&args["snap"])
        } else {
            None
        };
        body.speed = (speed * 3.6 / 5.) as u8;
        if body.speed > 44 {
            body.speed = 0
        }
        Ok((self.emit(body, "", now)?, contribute))
    }
    fn photo(&self, index: usize, text: &str) -> Result<Photo, String> {
        if self.body.mode == 1 {
            return Err("photo-coarse".into());
        }
        if text.len() > 174764 || self.photos.len() >= 1024 {
            return Err("photo-too-big".into());
        }
        let raw = Zeroizing::new(
            STANDARD
                .decode(text)
                .or_else(|_| B64.decode(text))
                .map_err(|_| "photo-unreadable")?,
        );
        if raw.is_empty() {
            return Err("photo-empty".into());
        }
        if raw.len() + 28 > 131072 {
            return Err("photo-too-big".into());
        }
        let info = [
            b"pulsemesh/photo/1".as_slice(),
            &self.body.plan,
            &(index as u32).to_be_bytes(),
        ]
        .concat();
        let sealed = seal(&derive(self.key.as_bytes(), &info), &[], &raw)?;
        let hash: [u8; 32] = Sha256::digest(&sealed).into();
        let mut chain = b"pulsemesh/photo-chain/1".to_vec();
        chain.extend(self.body.chain);
        var(&mut chain, index as u64);
        chain.extend_from_slice(&hash);
        Ok(Photo {
            index,
            sealed,
            hash,
            head: Sha256::digest(chain).into(),
        })
    }
    pub fn mark(&mut self, args: &Value, now: u64) -> Result<Vec<Vec<u8>>, String> {
        let mut body = self.body.clone();
        let index = args["index"]
            .as_u64()
            .filter(|v| *v > 0 && *v <= body.outcomes.len() as u64)
            .ok_or("unknown stop")? as usize;
        let outcome = args["outcome"]
            .as_u64()
            .filter(|v| (1..=3).contains(v))
            .ok_or("invalid outcome")? as u8;
        let reason = if args["reason"].is_null() {
            0
        } else {
            args["reason"]
                .as_u64()
                .filter(|v| *v <= 5)
                .ok_or("invalid reason")? as u8
        };
        let photo = args["photoBase64"]
            .as_str()
            .filter(|t| !t.is_empty())
            .map(|v| self.photo(index, v))
            .transpose()?;
        if let Some(p) = &photo {
            body.chain = p.head
        }
        body.outcomes[index - 1] = outcome;
        let mark = (index, reason, photo.is_some());
        body.last = Some(mark);
        body.reasons.retain(|v| v.0 != index);
        if outcome != 1 {
            body.reasons.push(mark);
            if body.reasons.len() > 16 {
                body.reasons.remove(0);
            }
        }
        while body.index < body.outcomes.len() && body.outcomes[body.index] != 0 {
            body.index += 1
        }
        if body.state == 1 {
            body.state = 2
        }
        body.position = None;
        body.speed = 0;
        let records = self.emit(body, args["note"].as_str().unwrap_or_default(), now)?;
        if let Some(p) = photo {
            self.photos.push(p)
        }
        Ok(records)
    }
    pub fn proof(photos: &[Photo], request: &[u8]) -> Option<Vec<u8>> {
        if request.len() != 36 {
            return None;
        }
        let id = &request[4..];
        match &request[..4] {
            b"PMTF" => {
                let mut out = b"PMTB".to_vec();
                let data = photos
                    .iter()
                    .find(|p| p.hash == id)
                    .map(|p| p.sealed.as_slice())
                    .unwrap_or_default();
                var(&mut out, data.len() as u64);
                out.extend(data);
                Some(out)
            }
            b"PMTL" => {
                let mut out = b"PMTA".to_vec();
                let n = photos
                    .iter()
                    .position(|p| p.head == id)
                    .map_or(0, |i| i + 1);
                var(&mut out, n as u64);
                for p in &photos[..n] {
                    var(&mut out, p.index as u64);
                    out.extend(p.hash)
                }
                Some(out)
            }
            _ => None,
        }
    }
}

impl Run {
    /// Only updates signed by the key in the validated ticket can resume
    /// the publish cursor. A follower may know the AEAD key, never this key.
    pub fn resume(&mut self, p: &Packet<'_>, now: u64) -> Result<(), String> {
        if p.cursor.generation != self.cursor.generation || p.cursor.seq <= self.cursor.seq {
            return Err("stale cursor".into());
        }
        let plain = self.link.open(p, now)?;
        let body = Body::read(
            p.verify(&self.key.verifying_key(), &plain)?,
            now,
            self.until,
        )?;
        if body.plan != self.body.plan
            || body.mode != self.body.mode
            || body.outcomes.len() != self.stops.len()
        {
            return Err("wrong plan".into());
        }
        self.cursor = p.cursor.clone();
        self.body = body;
        Ok(())
    }
}
