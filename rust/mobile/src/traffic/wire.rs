//! PMB1 speed batches, PMI1 incidents and the PMF1 one-hop wrapper.
use super::*;

pub(super) const TYPES: [(&str, u64, u64); 13] = [
    ("crash", 900, 120),
    ("hazard on road", 600, 60),
    ("closure report", 1800, 300),
    ("standstill", 600, 0),
    ("police", 1800, 0),
    ("road works", 1800, 45),
    ("stopped vehicle", 600, 45),
    ("object on road", 900, 60),
    ("slippery surface", 1800, 45),
    ("poor visibility", 1800, 0),
    ("animal on road", 600, 0),
    ("signal outage", 1800, 60),
    ("hazard on shoulder", 600, 0),
];
pub(super) fn both(kind: usize) -> bool {
    matches!(kind, 9 | 10 | 12)
}
pub(super) fn types() -> Value {
    Value::Array(
        TYPES
            .iter()
            .enumerate()
            .map(|(i, (name, ttl, penalty))| {
                json!({"type":i+1,"name":name,"informational":*penalty==0,"defaultTtlSeconds":ttl,
            "appliesBoth":both(i+1),"penaltySeconds":penalty})
            })
            .collect(),
    )
}
pub(super) fn topic(epoch: &[u8; 8], (x, y): Cell, window: u64) -> String {
    let shard = Sha256::digest(format!("{x}/{y}"))[0] % 16;
    format!(
        "/rangefind/pulsemesh/1/{}/{}/{}/{}/{}",
        hex::encode(epoch),
        x >> 6,
        y >> 6,
        window,
        shard
    )
}
pub(super) fn topic_windows(now: u64) -> ([u64; 3], usize) {
    let mut windows = [0u64; 3];
    let mut len = 1;
    windows[0] = now / 300;
    if now % 300 < 30 {
        windows[len] = (now / 300).saturating_sub(1);
        len += 1;
    }
    if now % 300 >= 270 {
        windows[len] = now / 300 + 1;
        len += 1;
    }
    (windows, len)
}
pub(super) fn topics_for(epoch: &[u8; 8], zones: &BTreeSet<Cell>, windows: &[u64]) -> Vec<String> {
    let mut topics = Vec::with_capacity(windows.len() * zones.len() * 16);
    let prefix = hex::encode(epoch);
    for &window in windows {
        for (x, y) in zones {
            for shard in 0..16 {
                topics.push(format!(
                    "/rangefind/pulsemesh/1/{prefix}/{x}/{y}/{window}/{shard}"
                ))
            }
        }
    }
    topics
}
#[cfg(test)]
pub(super) fn topics(epoch: &[u8; 8], zones: &BTreeSet<Cell>, now: u64) -> Vec<String> {
    let (windows, len) = topic_windows(now);
    topics_for(epoch, zones, &windows[..len])
}
#[derive(Clone, Copy, Debug)]
pub(super) enum Detail {
    Speed {
        speed: u8,
        quality: u8,
        meters: u64,
    },
    Incident {
        kind: usize,
        polarity: u8,
        ratio: u64,
    },
}
#[derive(Clone)]
pub(super) struct Sample {
    pub id: [u8; 16],
    pub key: Key,
    pub time: u64,
    pub until: u64,
    pub detail: Detail,
}
pub(super) fn array<const N: usize>(r: &mut &[u8]) -> Option<[u8; N]> {
    let (data, left) = r.split_at_checked(N)?;
    *r = left;
    data.try_into().ok()
}
impl Sample {
    pub fn new(key: Key, time: u64, detail: Detail) -> Self {
        let time = time / 15 * 15;
        let until = time
            + match detail {
                Detail::Speed { .. } => 90,
                Detail::Incident { kind, .. } => TYPES[kind - 1].1,
            };
        Sample {
            id: rand::random(),
            key,
            time,
            until,
            detail,
        }
    }
    pub fn encode(&self, epoch: &[u8; 8]) -> Vec<u8> {
        let mut out = match self.detail {
            Detail::Speed { .. } => b"PMB1\x01PMC1".to_vec(),
            Detail::Incident { .. } => b"PMI1".to_vec(),
        };
        out.extend(epoch);
        put(&mut out, self.key.0);
        put(&mut out, self.key.1);
        match self.detail {
            Detail::Speed {
                speed,
                quality,
                meters,
            } => {
                put(&mut out, self.time / 15);
                out.extend([speed, quality]);
                put(&mut out, meters);
                out.push((self.until - self.time) as u8)
            }
            Detail::Incident {
                kind,
                polarity,
                ratio,
            } => {
                put(&mut out, ratio);
                put(&mut out, self.time / 15);
                out.extend([kind as u8, polarity]);
                put(&mut out, self.until - self.time)
            }
        }
        out.extend(self.id);
        out.extend([3, 0]); // peer bond, no inline proof
        out
    }
    pub fn fresh(&self, now: u64) -> bool {
        self.time <= now + 15 && now.saturating_sub(self.time) <= 45 && self.until > now
    }
    pub fn parse(r: &mut &[u8], epoch: &[u8; 8], incident: bool) -> Option<Self> {
        let len = r.len();
        if array::<4>(r)? != if incident { *b"PMI1" } else { *b"PMC1" } || array::<8>(r)? != *epoch
        {
            return None;
        }
        let key = (var(r)?, var(r)?);
        if key.0 > u32::MAX.into() || key.1 > u32::MAX.into() {
            return None;
        }
        let ratio = if incident { var(r)? } else { 0 };
        let time = var(r)?.checked_mul(15)?;
        if ratio > 4095 {
            return None;
        }
        let [a, b] = array(r)?;
        let (ttl, detail) = if incident {
            let kind = a as usize;
            if !(1..=TYPES.len()).contains(&kind) || !(1..=3).contains(&b) {
                return None;
            }
            let ttl = var(r)?;
            if !(300..=TYPES[kind - 1].1).contains(&ttl) {
                return None;
            }
            (
                ttl,
                Detail::Incident {
                    kind,
                    polarity: b,
                    ratio,
                },
            )
        } else {
            let meters = var(r)?;
            let [ttl] = array(r)?;
            if a > 44 || !(1..=7).contains(&b) || meters > 100000 || !(1..=90).contains(&ttl) {
                return None;
            }
            (
                ttl.into(),
                Detail::Speed {
                    speed: a,
                    quality: b,
                    meters,
                },
            )
        };
        let id = array(r)?;
        if array::<2>(r)? != [3, 0] || len - r.len() > 96 {
            return None;
        }
        Some(Sample {
            key,
            id,
            time,
            until: time.checked_add(ttl)?,
            detail,
        })
    }
}
pub(super) fn read(mut r: &[u8], epoch: &[u8; 8], now: u64) -> Option<Vec<Sample>> {
    if r.len() > 8192 {
        return None;
    }
    let incident = r.starts_with(b"PMI1");
    let n = if let Some(bytes) = r.strip_prefix(b"PMB1") {
        r = bytes;
        var(&mut r)?
    } else {
        1
    };
    if !(1..=16).contains(&n) {
        return None;
    }
    let mut out = vec![];
    for _ in 0..n {
        out.push(Sample::parse(&mut r, epoch, incident).filter(|s| s.fresh(now))?)
    }
    r.is_empty().then_some(out)
}
pub(super) fn forward(epoch: &[u8; 8], encoded: Vec<u8>) -> Vec<u8> {
    let mut out = b"PMF1".to_vec();
    out.extend(epoch);
    put(&mut out, rand::random::<u64>() % 10000);
    out.extend(encoded);
    out
}
pub(super) fn unwrap_forward<'a>(data: &'a [u8], epoch: &[u8; 8]) -> Option<(u64, &'a [u8])> {
    let mut r = data.strip_prefix(b"PMF1")?.strip_prefix(epoch)?;
    let delay = var(&mut r)?;
    (delay <= 10000 && (r.starts_with(b"PMB1") || r.starts_with(b"PMI1"))).then_some((delay, r))
}
