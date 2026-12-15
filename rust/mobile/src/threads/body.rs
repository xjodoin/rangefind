//! PMTP progress, shared by publishing and following clients. A coarse
//! record never includes coordinates or a road reference.
use super::*;

pub(super) fn travel(mode: &Value) -> u8 {
    match mode.as_str() {
        Some("car") => 1,
        Some("bike") => 2,
        Some("foot") => 3,
        _ => 0,
    }
}
fn name(mode: u8) -> Option<&'static str> {
    match mode {
        1 => Some("car"),
        2 => Some("bike"),
        3 => Some("foot"),
        _ => None,
    }
}
type Mark = (usize, u8, bool);
fn mark((index, reason, photo): Mark) -> Value {
    json!({"stopIndex":index,"reasonCode":reason,"photo":photo})
}
#[derive(Clone, Default)]
pub(super) struct Body {
    pub time: u64,
    pub state: u8,
    pub mode: u8,
    pub travel: u8,
    pub plan: [u8; 8],
    pub index: usize,
    pub outcomes: Vec<u8>,
    pub last: Option<Mark>,
    pub reasons: Vec<Mark>,
    pub chain: [u8; 32],
    pub position: Option<(u64, u64, u16)>,
    pub speed: u8,
}
impl Body {
    pub fn encode(&self, note: &str) -> Result<Vec<u8>, String> {
        if note.len() > 64 {
            return Err("note exceeds 64 bytes".into());
        }
        let mut head = b"PMTP".to_vec();
        var(&mut head, self.time);
        head.extend([self.state, self.mode, self.travel]);
        let (leaf, geom, ratio) = self.position.filter(|_| self.mode == 2).unwrap_or_default();
        var(&mut head, leaf);
        var(&mut head, geom);
        var(&mut head, ratio.into());
        head.push(self.speed);
        var(&mut head, self.index as u64);
        head.extend(self.plan);
        var(&mut head, self.outcomes.len() as u64);
        for chunk in self.outcomes.chunks(4) {
            head.push(chunk.iter().rev().fold(0, |v, b| (v << 2) | b));
        }
        for skip in 0..=self.reasons.len() {
            let mut out = head.clone();
            let mut reasons = self.reasons[skip..].to_vec();
            reasons.sort_unstable();
            let flags = self.last.is_some() as u8
                | ((!reasons.is_empty() as u8) << 1)
                | (((self.chain != [0; 32]) as u8) << 2);
            out.push(flags);
            if let Some((i, reason, photo)) = self.last {
                var(&mut out, i as u64);
                out.extend([self.outcomes[i - 1], reason, photo as u8]);
            }
            if !reasons.is_empty() {
                var(&mut out, reasons.len() as u64);
                for (i, reason, photo) in reasons {
                    var(&mut out, i as u64);
                    out.push(reason | ((photo as u8) << 7))
                }
            }
            if flags & 4 != 0 {
                out.extend(self.chain)
            }
            var(&mut out, note.len() as u64);
            out.extend(note.as_bytes());
            if out.len() <= 164 {
                return Ok(out);
            }
        }
        Err("thread update too large".into())
    }
    pub fn read(data: &[u8], now: u64, end: u64) -> Result<Self, String> {
        let mut r = Reader(data);
        r.check(b"PMTP")?;
        let time = r.var()?;
        let [state, mode, travel] = r.array()?;
        if time + 120 < now
            || time > now + 15
            || time > end
            || !(1..=6).contains(&state)
            || !(1..=2).contains(&mode)
            || travel > 3
        {
            return Err("invalid or stale update".into());
        }
        let fields = (r.var()?, r.var()?, r.count(4095)? as u16);
        let position = (fields != (0, 0, 0)).then_some(fields);
        let speed = r.take(1)?[0];
        let index = r.count(1024)?;
        let plan = r.array()?;
        let count = r.count(1024)?;
        if index > count || speed > 44 || (mode == 1 && position.is_some()) {
            return Err("invalid progress".into());
        }
        let packed = r.take(count.div_ceil(4))?;
        let outcomes: Vec<u8> = (0..count)
            .map(|i| packed[i / 4] >> (2 * (i % 4)) & 3)
            .collect();
        let flags = r.take(1)?[0];
        if flags > 7 {
            return Err("unknown mark".into());
        }
        let mut last = None;
        if flags & 1 != 0 {
            let i = r.count(count)?;
            let [outcome, reason, photo] = r.array()?;
            if i == 0 || outcomes[i - 1] != outcome || outcome == 0 || photo > 1 {
                return Err("bad stop".into());
            }
            last = Some((i, reason, photo != 0));
        }
        let mut reasons = Vec::new();
        if flags & 2 != 0 {
            let mut prev = 0;
            for _ in 0..r.count(16)? {
                let i = r.count(count)?;
                let code = r.take(1)?[0];
                if i <= prev {
                    return Err("bad stop reason".into());
                }
                prev = i;
                reasons.push((i, code & 127, code >= 128));
            }
        }
        let chain = if flags & 4 != 0 {
            let v = r.array()?;
            if v == [0; 32] {
                return Err("empty photo chain".into());
            }
            v
        } else {
            [0; 32]
        };
        let n = r.count(64)?;
        r.take(n)?;
        r.end()?;
        Ok(Self {
            time,
            state,
            mode,
            travel,
            plan,
            index,
            outcomes,
            last,
            reasons,
            chain,
            position,
            speed,
        })
    }
    pub fn status(&self, now: u64) -> Value {
        let age = (self.time != 0).then(|| now.saturating_sub(self.time));
        let live = age.is_some_and(|age| age <= 90);
        let has = live && self.position.is_some();
        let last=self.last.map(|(i,reason,photo)|json!({"stopIndex":i,"outcome":self.outcomes[i-1],"reasonCode":reason,"hasPhoto":photo}));
        json!({"live":live,"ageSeconds":age,"hasPosition":has,"state":self.state.max(1),
        "row":if has{"thread-only"}else{"neither"},"claim":if has{"live position, static-metric ETA"}else{"scheduled prediction only"},
        "stopIndex":self.index,"outcomes":self.outcomes,"lastOutcome":last,
        "stopReasons":self.reasons.iter().copied().map(mark).collect::<Vec<_>>(),
        "photoChain":(self.chain!=[0;32]).then(||hex::encode(self.chain)),
        "travelMode":self.travel,"travelModeName":name(self.travel)})
    }
    pub fn eta(&self, route: &Value, now: u64) -> Value {
        if self.time == 0 || matches!(self.state, 4 | 5) {
            return Value::Null;
        }
        let age = now.saturating_sub(self.time);
        let wanted = name(self.travel);
        let profile = route["profile"].as_str();
        let mismatch = profile.is_some() && wanted.is_some() && profile != wanted;
        let outcome = self.outcomes.first().copied().unwrap_or(0);
        let basis = if mismatch {
            "mismatched"
        } else if wanted.is_none() || profile.is_none() {
            "unstated"
        } else {
            "matched"
        };
        let mut eta = json!({"profile":profile,"profileBasis":basis,"travelModeMismatch":mismatch,"travelModeName":wanted,
            "observationAgeSeconds":age,"outcome":outcome,"reasonCode":null});
        if outcome == 1 {
            return Value::Null;
        }
        if outcome >= 2 {
            let mark = self
                .reasons
                .iter()
                .find(|v| v.0 == 1)
                .or_else(|| self.last.as_ref().filter(|v| v.0 == 1));
            eta["reasonCode"] = json!(mark.map(|m| m.1));
            eta["secondsFromNow"] = Value::Null;
            eta["basis"] = json!("marked");
            eta["positionBasis"] = json!("none");
            eta["stale"] = json!(false);
            return eta;
        }
        if self.index > 0 || self.position.is_none() {
            return Value::Null;
        }
        let Some(seconds) = route["seconds"].as_f64().filter(|v| *v >= 0.0) else {
            return Value::Null;
        };
        eta["secondsFromNow"] = json!((seconds - age as f64).max(0.0));
        eta["basis"] = json!(if route["liveApplied"].as_u64().unwrap_or(0) > 0 {
            "live-traffic"
        } else {
            "static-metric"
        });
        eta["positionBasis"] = json!("reported-position");
        eta["stale"] = json!(age > 90);
        eta
    }
}
