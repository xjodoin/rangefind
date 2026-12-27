//! Delivery peers vouch for traffic. Weight a peer's latest vote once per
//! observed segment update, independent of how often the UI polls status.
use super::*;
#[derive(Default)]
pub(super) struct Ledger(HashMap<String, (i32, u64)>);
impl Ledger {
    pub fn get(&self, peer: &str) -> i32 {
        self.0.get(peer).map_or(1000, |v| v.0)
    }
    fn adjust(&mut self, peer: &str, delta: i32, now: u64) {
        if peer == "self"
            || peer.starts_with("demo:")
            || (self.0.len() >= 256 && !self.0.contains_key(peer))
        {
            return;
        }
        let (score, _) = self.0.entry(peer.into()).or_insert((1000, now));
        *score = (*score + delta).clamp(250, 2000)
    }
    fn age(&mut self, now: u64) {
        self.0.retain(|_, (v, since)| {
            let elapsed = now.saturating_sub(*since) / 60;
            if elapsed > 1440 {
                return false;
            }
            if elapsed > 0 {
                // Closed-form exponential decay matching 1% per minute toward 1000.
                let decayed = 1000.0 + f64::from(*v - 1000) * 0.99_f64.powi(elapsed as i32);
                *v = decayed.round() as i32;
                *since += elapsed * 60;
            }
            *v != 1000
        });
    }
}
impl Traffic {
    pub(super) fn penalize(&mut self, peer: &str, now: u64) {
        self.trust.adjust(peer, -500, now)
    }
    pub(super) fn feedback(&mut self, now: u64) {
        self.trust.age(now);
        for rows in self.rows.values_mut() {
            let Some(agg) = aggregate(rows.iter(), now).filter(|v| v.count >= 3) else {
                continue;
            };
            let mut peers = BTreeSet::new();
            for row in rows.iter_mut().rev() {
                let Detail::Speed { speed, .. } = row.sample.detail else {
                    continue;
                };
                if row.sample.until <= now || !peers.insert(row.peer.clone()) || row.reviewed {
                    continue;
                }
                row.reviewed = true;
                match speed.abs_diff(agg.speed) {
                    0 | 1 => self.trust.adjust(&row.peer, 25, now),
                    3.. => self.trust.adjust(&row.peer, -100, now),
                    _ => {}
                }
            }
        }
        for row in self.rows.values_mut().flatten() {
            row.trust = self.trust.get(&row.peer)
        }
    }
}
