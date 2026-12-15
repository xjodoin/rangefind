//! Live drive publication, following and bounded catch-up. The transport sees
//! only authenticated ciphertext, public request cursors and opaque commitments.
mod body;
mod run;
mod wire;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use body::{travel, Body};
use ed25519_dalek::SigningKey;
use rand::seq::SliceRandom;
use run::Run;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    time::{SystemTime, UNIX_EPOCH},
};
use wire::*;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn decode(v: &Value) -> Result<Vec<u8>, String> {
    B64.decode(v.as_str().ok_or("missing capability")?)
        .map_err(|_| "malformed capability".into())
}

struct Follow {
    link: Link,
    cert: Option<Certificate>,
    cursor: Cursor,
    body: Body,
    fork: Option<u64>,
    history: VecDeque<Cursor>,
    pending: VecDeque<Vec<u8>>,
}
impl Follow {
    fn accept(&mut self, p: &Packet<'_>, now: u64) -> Result<(), String> {
        let plain = self.link.open(p, now)?;
        let gen = p.cursor.generation;
        if gen < self.cursor.generation || self.cert.as_ref().is_some_and(|c| gen < c.generation) {
            return Err("stale authority".into());
        }
        if plain.starts_with(b"PMTC") {
            let c = Certificate::verify(&plain, &self.link, now)?;
            if c.generation != gen
                || self
                    .cert
                    .as_ref()
                    .is_some_and(|old| gen == old.generation && c.day != old.day)
            {
                return Err("conflicting authority".into());
            }
            self.cert = Some(c);
            for bytes in std::mem::take(&mut self.pending) {
                if let Ok(packet) = Packet::read(&mut Reader(&bytes)) {
                    let _ = self.accept(&packet, now);
                }
            }
            return Ok(());
        }
        if self.fork == Some(gen) {
            return Err("authority frozen".into());
        }
        let key = if self.link.delegated {
            let Some(c) = &self
                .cert
                .as_ref()
                .filter(|c| c.generation == gen && c.end + 300 >= now)
            else {
                if self.pending.len() == 32 {
                    self.pending.pop_front();
                }
                self.pending.push_back(p.raw.to_vec());
                return Err("awaiting certificate".into());
            };
            &c.day
        } else {
            if gen != 1 {
                return Err("invalid direct authority".into());
            }
            &self.link.root
        };
        let body = Body::read(p.verify(key, &plain)?, now, self.link.end)?;
        if self
            .cert
            .as_ref()
            .is_some_and(|c| body.time > c.end + 300 || (c.plan != [0; 8] && c.plan != body.plan))
        {
            return Err("outside day authority".into());
        }
        let seq = p.cursor.seq;
        if gen == self.cursor.generation {
            if self
                .history
                .iter()
                .any(|c| c.seq == seq && c.hash != p.cursor.hash)
                || (seq == self.cursor.seq + 1 && p.previous != self.cursor.hash)
            {
                self.fork = Some(gen);
                return Err("authority fork".into());
            }
            if seq <= self.cursor.seq {
                return Err("replayed update".into());
            }
        } else {
            self.history.clear()
        }
        if self.history.len() == 240 {
            self.history.pop_front();
        }
        self.cursor = p.cursor.clone();
        self.history.push_back(self.cursor.clone());
        self.body = body;
        Ok(())
    }
}
#[derive(Default)]
pub struct Threads {
    run: Option<Run>,
    follow: Option<Follow>,
    epoch: Option<[u8; 32]>,
    out: VecDeque<(String, Vec<u8>)>,
    cache: VecDeque<(u64, Vec<u8>)>,
    last_poll: u64,
    // Proofs stay retrievable briefly after a run finishes.
    finished: Option<(u64, Vec<run::Photo>)>,
}
impl Threads {
    pub fn call(&mut self, args: &Value, epoch: &str) -> Result<Value, String> {
        let now = now();
        let action = args["action"].as_str().unwrap_or("status");
        let parsed = hex::decode(epoch).ok().and_then(|v| v.try_into().ok());
        if self.epoch != parsed {
            *self = Self {
                epoch: parsed,
                ..Default::default()
            }
        }
        if self.run.as_ref().is_some_and(|r| r.until < now) {
            self.run = None;
        }
        if self.follow.as_ref().is_some_and(|f| f.link.end < now) {
            self.follow = None;
        }
        if self.finished.as_ref().is_some_and(|(end, _)| *end < now) {
            self.finished = None;
        }
        let mut result = json!({});
        match action {
            "shareDrive" | "acceptJob" => {
                let mut new = Run::start(args, parsed.ok_or("missing graph epoch")?, now)?;
                if let Some(run) = &mut self.run {
                    if new.link.root == run.link.root
                        && new.cursor.generation == run.cursor.generation
                    {
                        // Reopening a ticket on Activity recreation must not
                        // sign a second sequence 1 or announce completion.
                        if new.body.plan != run.body.plan {
                            return Err("conflicting plan".into());
                        }
                        new.cursor = run.cursor.clone();
                        new.body = run.body.clone();
                        new.photos = std::mem::take(&mut run.photos);
                    } else {
                        self.finish(&Value::Null, now)?
                    }
                }
                if new.ticket {
                    // Whitelist fields. Never echo the unsealed publisher seed.
                    for key in ["job", "ticket", "customerUrl"] {
                        result[key] = args[key].clone()
                    }
                    result["lastAction"] = json!({"emitted":true});
                }
                self.run = Some(new);
                self.last_poll = 0;
            }
            "location" => {
                let mut may_contribute = true;
                if let Some(run) = &mut self.run {
                    let (records, allow) = run.fix(args, now)?;
                    may_contribute = allow;
                    self.publish(records, now);
                }
                result["contributeTraffic"] = json!(may_contribute);
            }
            "markStop" => {
                let marks = self
                    .run
                    .as_mut()
                    .ok_or_else(|| "no-run".to_owned())
                    .and_then(|r| r.mark(args, now));
                result["lastAction"] = match marks {
                    Ok(records) => {
                        self.publish(records, now);
                        json!({"emitted":true,"photoRefused":false})
                    }
                    Err(reason) => {
                        json!({"emitted":false,"reason":reason,"photoRefused":reason.starts_with("photo-")})
                    }
                };
            }
            "endDrive" => self.finish(args, now)?,
            "followDrive" => {
                let link = args["link"]
                    .as_str()
                    .ok_or("missing follow link")?
                    .trim()
                    .rsplit('#')
                    .next()
                    .unwrap();
                let raw = B64.decode(link).map_err(|_| "invalid follow link")?;
                let link = Link::new(&raw, parsed.ok_or("missing graph epoch")?, now)?;
                self.follow = Some(Follow {
                    link,
                    cert: None,
                    cursor: Cursor::default(),
                    body: Body::default(),
                    fork: None,
                    history: VecDeque::new(),
                    pending: VecDeque::new(),
                });
                self.last_poll = 0;
                result["lastAction"] = json!({"emitted":true});
            }
            "stopFollowing" => self.follow = None,
            "followedEta" => {
                return Ok(
                    json!({"eta":self.follow.as_ref().map(|f|f.body.eta(&args["_route"],now))}),
                )
            }
            "followed" | "tick" | "status" => {}
            _ => return Err("unknown thread action".into()),
        }
        let mut status = self.status();
        if action == "followed" && status["following"]["hasPosition"] == true {
            for key in ["lat", "lon"] {
                status["following"][key] = args["_position"][key].clone()
            }
        }
        status
            .as_object_mut()
            .unwrap()
            .append(result.as_object_mut().unwrap());
        Ok(status)
    }
    fn finish(&mut self, args: &Value, now: u64) -> Result<(), String> {
        if args["silent"] == true {
            self.run = None;
            self.out.clear();
            return Ok(());
        }
        if let Some(run) = &mut self.run {
            let records = run.finish(args, now)?;
            self.publish(records, now);
            self.finished = self.run.take().map(|r| (now + 600, r.photos));
        }
        Ok(())
    }
    fn publish(&mut self, records: Vec<Vec<u8>>, now: u64) {
        let Some(run) = &self.run else { return };
        for record in records {
            let topic = run.link.address(&record[12..20]);
            if self.cache.len() == 240 {
                self.cache.pop_front();
            }
            self.cache.push_back((now, record.clone()));
            if self.out.len() == 240 {
                self.out.pop_front();
            }
            self.out.push_back((topic.clone(), record.clone()));
            if let Some(f) = &mut self.follow {
                if let Ok(p) = Packet::read(&mut Reader(&record)) {
                    let _ = f.accept(&p, now);
                }
            }
        }
    }
    pub fn followed_position(&self) -> Option<(u64, u64, u16)> {
        self.follow
            .as_ref()
            .filter(|f| f.link.end >= now())?
            .body
            .position
    }
    pub fn status(&self) -> Value {
        let now = now();
        json!({"threadsAvailable":self.epoch.is_some(),
            "thread":self.run.as_ref().filter(|r|r.until>=now).map(Run::status),
            "following":self.follow.as_ref().filter(|f|f.link.end>=now).map(|f|f.body.status(now))})
    }
    pub fn drain(&mut self) -> Vec<(String, Vec<u8>)> {
        self.out.drain(..).collect()
    }
    pub fn publishing(&self) -> Vec<String> {
        let time = now();
        self.run
            .iter()
            .filter(|r| r.until >= time)
            .flat_map(|run| run.link.tags(time).map(|tag| run.link.address(&tag)))
            .collect()
    }
    pub fn topics(&self) -> Vec<String> {
        let now = now();
        let mut topics = vec![];
        if let Some(r) = self.run.as_ref().filter(|r| r.until >= now) {
            topics.push(r.link.address(&r.link.tag(now / 300)))
        }
        if let Some(f) = self.follow.as_ref().filter(|f| f.link.end >= now) {
            topics.extend(f.link.tags(now).map(|t| f.link.address(&t)))
        }
        topics.extend(self.out.iter().map(|p| p.0.clone()));
        topics.sort();
        topics.dedup();
        topics
    }
    pub fn receive(&mut self, topic: &str, payload: &[u8]) -> Result<(), String> {
        let mut r = Reader(payload);
        let packet = Packet::read(&mut r)?;
        r.end()?;
        let follow = self.follow.as_mut().ok_or("no subscription")?;
        if topic != follow.link.address(&packet.tag) {
            return Err("wrong topic".into());
        }
        follow.accept(&packet, now())
    }
}

impl Threads {
    /// PMR1 catch-up mixes the three window tags with a random decoy. No
    /// plaintext locations, plans, signing seeds or link secrets are sent.
    pub fn requests(&mut self) -> Vec<Vec<u8>> {
        let now = now();
        if now < self.last_poll + 10 {
            return vec![];
        }
        self.last_poll = now;
        let query = |link: &Link, cursor: &Cursor| {
            let mut tags = link
                .tags(now)
                .map(|v| (v, cursor.generation, cursor.seq))
                .to_vec();
            tags.push((
                rand::random(),
                rand::random::<u64>() % 64,
                rand::random::<u64>() % 64,
            ));
            tags.shuffle(&mut rand::thread_rng());
            let mut out = b"PMR1".to_vec();
            out.extend(&link.epoch[..8]);
            var(&mut out, 4);
            for (tag, g, s) in tags {
                out.extend(tag);
                var(&mut out, g);
                var(&mut out, s)
            }
            out
        };
        let mut out = vec![];
        if let Some(f) = self.follow.as_ref().filter(|f| f.link.end >= now) {
            out.push(query(&f.link, &f.cursor))
        }
        if let Some(r) = self
            .run
            .as_ref()
            .filter(|r| r.until >= now && r.catching_up)
        {
            out.push(query(&r.link, &r.cursor))
        }
        out
    }
    pub fn respond(&self, request: &[u8]) -> Option<Vec<u8>> {
        let now = now();
        if request.starts_with(b"PMTF") || request.starts_with(b"PMTL") {
            let mut empty = None;
            for photos in self.run.iter().map(|r| &r.photos).chain(
                self.finished
                    .iter()
                    .filter(|(end, _)| *end >= now)
                    .map(|v| &v.1),
            ) {
                let reply = Run::proof(photos, request)?;
                if reply.len() > 5 {
                    return Some(reply);
                }
                empty = Some(reply);
            }
            return empty;
        }
        let mut r = Reader(request);
        r.check(b"PMR1").ok()?;
        let epoch = self.epoch?;
        r.check(&epoch[..8]).ok()?;
        let count = r.count(16).ok()?;
        if !matches!(count, 4 | 8 | 16) {
            return None;
        }
        let mut out = b"PMM1".to_vec();
        out.extend(&epoch[..8]);
        var(&mut out, count as u64);
        let mut seen = Vec::new();
        for _ in 0..count {
            let tag = r.array::<8>().ok()?;
            let since = (r.var().ok()?, r.var().ok()?);
            if since.0 > u32::MAX.into() {
                return None;
            }
            out.extend(tag);
            if seen.contains(&tag) {
                var(&mut out, 0);
                continue;
            }
            seen.push(tag);
            let mut records = vec![];
            for (_, data) in self.cache.iter().filter(|(time, _)| *time + 600 >= now) {
                if data[12..20] != tag {
                    continue;
                }
                let p = Packet::read(&mut Reader(data)).ok()?;
                if (p.cursor.generation, p.cursor.seq) > since {
                    records.push(data)
                }
            }
            var(&mut out, records.len() as u64);
            for bytes in records {
                out.extend(bytes)
            }
        }
        r.end().ok()?;
        Some(out)
    }
    pub fn response(&mut self, bytes: &[u8]) {
        // Parse and bound a whole reply before applying any signed update.
        let Some(epoch) = self.epoch else { return };
        let Ok(records) = read_reply(bytes, &epoch) else {
            return;
        };
        let now = now();
        for p in records {
            if let Some(f) = &mut self.follow {
                let _ = f.accept(&p, now);
            }
            if let Some(run) = self.run.as_mut().filter(|run| run.catching_up) {
                let _ = run.resume(&p, now);
            }
        }
    }
}
fn read_reply<'a>(bytes: &'a [u8], epoch: &[u8; 32]) -> Result<Vec<Packet<'a>>, String> {
    let mut r = Reader(bytes);
    r.check(b"PMM1")?;
    r.check(&epoch[..8])?;
    let mut records = vec![];
    for _ in 0..r.count(16)? {
        let tag = r.array::<8>()?;
        for _ in 0..r.count(240)? {
            let p = Packet::read(&mut r)?;
            if p.tag != tag || records.len() >= 3 * 240 {
                return Err("bad reply".into());
            }
            records.push(p)
        }
    }
    r.end()?;
    records.sort_by_key(|p| (p.cursor.generation, p.cursor.seq));
    Ok(records)
}

#[cfg(test)]
mod tests;
