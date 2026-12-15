//! Opportunistic, bounded traffic sync. PMG1 compares zone folds, PMD1
//! identifies differences and PMQ1 requests shuffled cells with decoys.
//! Public traffic only. Private speed reports are never returned in a
//! digest or snapshot, even when our own forwarded packet comes back.
use super::*;
use rand::seq::SliceRandom;

const MAX_ROWS: usize = 4096;
const MAX_SYNC_BYTES: usize = 512 * 1024;

#[derive(Default)]
pub(super) struct SyncState {
    requested: BTreeMap<Cell, u64>,
    waiting: BTreeSet<Cell>,
    polls: BTreeMap<Cell, u64>,
    last: u64,
    pub rounds: u64,
    pub snapshots: u64,
    pub cells: u64,
}
#[derive(Default, PartialEq, Eq, Debug)]
struct Fold {
    count: u64,
    newest: u64,
    xor: [u8; 8],
}
impl Fold {
    fn add(&mut self, n: u64, id: &[u8], bucket: u64) {
        self.count += n;
        self.newest = self.newest.max(bucket);
        for (a, b) in self.xor.iter_mut().zip(id) {
            *a ^= *b
        }
    }
}
fn combined(digest: &BTreeMap<Cell, Fold>) -> Fold {
    let mut fold = Fold::default();
    for entry in digest.values() {
        fold.add(entry.count, &entry.xor, entry.newest)
    }
    fold
}
fn header(magic: &[u8; 4], epoch: &[u8; 8]) -> Vec<u8> {
    [magic.as_slice(), epoch].concat()
}
fn point(r: &mut &[u8], limit: u64) -> Option<Cell> {
    let c = (var(r)?, var(r)?);
    (c.0 < limit && c.1 < limit).then_some(c)
}
fn add_point(out: &mut Vec<u8>, (x, y): Cell) {
    put(out, x);
    put(out, y)
}
fn batches(wanted: &BTreeSet<Cell>) -> Vec<Vec<Cell>> {
    let mut rng = rand::thread_rng();
    let mut chosen: Vec<_> = wanted.iter().copied().collect();
    chosen.shuffle(&mut rng);
    // Keep route order out of the stream. Three disjoint requests let
    // transport rotate delivery across peers. At least 30% are decoys.
    chosen.truncate(66);
    let mut batches = vec![];
    for group in 0..3 {
        let mut chunk = chosen
            .iter()
            .skip(group)
            .step_by(3)
            .copied()
            .collect::<Vec<_>>();
        if chunk.is_empty() {
            break;
        }
        let size = match chunk.len() {
            1..=5 => 8,
            6..=11 => 16,
            _ => 32,
        };
        let mut pool = BTreeSet::new();
        for &(x, y) in &chunk {
            for x in x.saturating_sub(3)..=(x + 3).min(32767) {
                for y in y.saturating_sub(3)..=(y + 3).min(32767) {
                    if !wanted.contains(&(x, y)) {
                        pool.insert((x, y));
                    }
                }
            }
        }
        let mut decoys: Vec<_> = pool.into_iter().collect();
        decoys.shuffle(&mut rng);
        chunk.extend(decoys.into_iter().take(size - chunk.len()));
        if chunk.len() != size {
            continue;
        }
        chunk.shuffle(&mut rng);
        batches.push(chunk)
    }
    batches
}
impl Traffic {
    fn shared(&self, now: u64) -> impl Iterator<Item = (Cell, &Sample)> {
        self.rows.iter().flat_map(move |(k, rows)| {
            let cell = self.roads[k].cell;
            rows.iter()
                .filter(move |r| {
                    r.sample.until > now
                        && !r.forwarded
                        && r.peer != "self"
                        && !r.peer.starts_with("demo:")
                })
                .map(move |r| (cell, &r.sample))
        })
    }
    fn digest(&self, z: Cell, now: u64) -> BTreeMap<Cell, Fold> {
        let mut digest: BTreeMap<Cell, Fold> = BTreeMap::new();
        for (cell, sample) in self.shared(now) {
            if zone(cell) == z && matches!(sample.detail, Detail::Speed { .. }) {
                digest
                    .entry(cell)
                    .or_default()
                    .add(1, &sample.id, sample.time / 15)
            }
        }
        digest
    }
    pub fn sync_requests(&mut self) -> Vec<Vec<u8>> {
        let Some(epoch) = self.epoch.filter(|_| !self.demo) else {
            return vec![];
        };
        let now = now();
        self.sync.requested.retain(|_, until| *until > now);
        self.sync.polls.retain(|_, until| *until > now);
        if now < self.sync.last + 10 {
            return vec![];
        }
        self.sync.last = now;
        self.sync.rounds += 1;
        let mut out = vec![];
        let zones = self.zones();
        for z in zones.iter().copied() {
            let have = combined(&self.digest(z, now));
            let mut msg = header(b"PMG1", &epoch);
            add_point(&mut msg, z);
            put(&mut msg, have.count);
            msg.extend(have.xor);
            self.sync.polls.insert(z, now + 20);
            out.push(msg);
        }
        self.sync
            .waiting
            .retain(|cell| zones.contains(&zone(*cell)));
        for cells in batches(&self.sync.waiting) {
            let mut msg = header(b"PMQ1", &epoch);
            put(&mut msg, cells.len() as u64);
            for c in cells {
                self.sync.waiting.remove(&c);
                self.sync.requested.insert(c, now + 20);
                self.sync.cells += 1;
                add_point(&mut msg, c)
            }
            out.push(msg)
        }
        out
    }
    pub fn sync_respond(&self, request: &[u8]) -> Option<Vec<u8>> {
        self.respond_at(request, now())
    }
    pub(super) fn respond_at(&self, request: &[u8], now: u64) -> Option<Vec<u8>> {
        if request.len() > 256 || self.demo {
            return None;
        }
        let epoch = self.epoch?;
        let mut r = request.get(4..)?.strip_prefix(&epoch)?;

        match &request[..4] {
            b"PMG1" => {
                let z = point(&mut r, 512)?;
                let digest = self.digest(z, now);
                let fold = combined(&digest);
                if !r.is_empty() {
                    let count = var(&mut r)?;
                    if r.len() != 8 {
                        return None;
                    }
                    if count == fold.count && r == fold.xor {
                        return Some(header(b"PMN1", &epoch));
                    }
                }
                let base = (now / 15).max(fold.newest);
                let mut out = header(b"PMD1", &epoch);
                add_point(&mut out, z);
                put(&mut out, base);
                put(&mut out, digest.len() as u64);
                for ((x, y), item) in digest {
                    out.extend([(x & 63) as u8, (y & 63) as u8]);
                    put(&mut out, item.count);
                    put(&mut out, base - item.newest);
                    out.extend(item.xor)
                }
                Some(out)
            }
            b"PMQ1" => {
                let count = var(&mut r)?;
                if !matches!(count, 8 | 16 | 32) {
                    return None;
                }
                let mut cells = vec![];
                let mut rows: BTreeMap<Cell, (Vec<&Sample>, Vec<&Sample>)> = BTreeMap::new();
                for _ in 0..count {
                    let c = point(&mut r, 32768)?;
                    if rows.insert(c, Default::default()).is_some() {
                        return None;
                    }
                    cells.push(c);
                }
                if !r.is_empty() {
                    return None;
                }
                let mut left = MAX_ROWS;
                for (c, sample) in self.shared(now) {
                    if left == 0 {
                        break;
                    }
                    if let Some((speeds, incidents)) = rows.get_mut(&c) {
                        if sample.time + 45 < now {
                            continue;
                        }
                        match sample.detail {
                            Detail::Speed { .. } => speeds.push(sample),
                            Detail::Incident { .. } if incidents.len() < 24 => {
                                incidents.push(sample)
                            }
                            _ => continue,
                        }
                        left -= 1
                    }
                }
                let mut out = header(b"PMS1", &epoch);
                put(&mut out, count);
                for c in cells {
                    add_point(&mut out, c);
                    let (speeds, incidents) = rows.remove(&c)?;
                    put(&mut out, speeds.len() as u64);
                    for sample in speeds {
                        out.extend(&sample.encode(&epoch)[5..]);
                    }
                    put(&mut out, incidents.len() as u64);
                    for sample in incidents {
                        out.extend(sample.encode(&epoch));
                    }
                }
                Some(out)
            }
            _ => None,
        }
    }
    pub fn sync_response(&mut self, peer: &str, data: &[u8], routing: &Routing) {
        if self.merge_sync(peer, data, routing).is_none() {
            self.dropped += 1
        }
    }
    fn merge_sync(&mut self, peer: &str, data: &[u8], routing: &Routing) -> Option<()> {
        if self.demo
            || data.len() > MAX_SYNC_BYTES
            || peer.len() > 128
            || peer.is_empty()
            || peer == "self"
            || peer.starts_with("demo:")
        {
            return None;
        }
        let epoch = self.epoch?;
        let mut r = data.get(4..)?.strip_prefix(&epoch)?;
        let now = now();
        match &data[..4] {
            b"PMN1" => r.is_empty().then_some(()),
            b"PMD1" => {
                let z = point(&mut r, 512)?;
                if self.sync.polls.get(&z)? < &now {
                    return None;
                }
                let base = var(&mut r)?;
                if base.abs_diff(now / 15) > 3 {
                    return None;
                }
                let count = var(&mut r)?;
                if count > 4096 {
                    return None;
                }
                let own = self.digest(z, now);
                let mut missing = BTreeSet::new();
                for _ in 0..count {
                    let [x, y] = wire::array(&mut r)?;
                    if x >= 64 || y >= 64 {
                        return None;
                    }
                    let c = (z.0 * 64 + u64::from(x), z.1 * 64 + u64::from(y));
                    let n = var(&mut r)?;
                    let age = var(&mut r)?;
                    let xor = wire::array::<8>(&mut r)?;
                    if n > 4096 {
                        return None;
                    }
                    if age <= 4
                        && n != 0
                        && !own.get(&c).is_some_and(|v| v.count == n && v.xor == xor)
                    {
                        missing.insert(c);
                    }
                }
                if !r.is_empty() {
                    return None;
                }
                self.sync.polls.remove(&z);
                let budget = 512usize.saturating_sub(self.sync.waiting.len());
                self.sync.waiting.extend(missing.into_iter().take(budget));
                Some(())
            }
            b"PMS1" => {
                let n = var(&mut r)?;
                if !matches!(n, 8 | 16 | 32) {
                    return None;
                }
                let mut cells = BTreeSet::new();
                let mut samples = vec![];
                for _ in 0..n {
                    let c = point(&mut r, 32768)?;
                    if self.sync.requested.get(&c)? < &now || !cells.insert(c) {
                        return None;
                    }
                    for incident in [false, true] {
                        let count = var(&mut r)?;
                        if count > if incident { 24 } else { 4096 } {
                            return None;
                        }
                        for _ in 0..count {
                            let s = Sample::parse(&mut r, &epoch, incident)?;
                            if samples.len() >= MAX_ROWS {
                                return None;
                            }
                            samples.push((c, s));
                        }
                    }
                }
                if !r.is_empty() {
                    return None;
                }
                for c in cells {
                    self.sync.requested.remove(&c);
                }
                let mut loaded = BTreeMap::new();
                for (c, sample) in samples {
                    if !sample.fresh(now) || self.seen.contains_key(&sample.id) {
                        continue;
                    }
                    if loaded.len() >= 256 && !loaded.contains_key(&sample.key) {
                        continue;
                    }
                    let road = loaded
                        .entry(sample.key)
                        .or_insert_with(|| self.cached_road(sample.key, routing));
                    let Some(road) = road else { continue };
                    if c != road.cell || !road.accepts(&sample) {
                        self.penalize(peer, now);
                        continue;
                    }
                    self.store(sample, road.clone(), peer.into(), false);
                    self.accepted += 1;
                }
                self.sync.snapshots += 1;
                Some(())
            }
            _ => None,
        }
    }
    pub(super) fn on_route(&mut self) {
        self.sync.waiting = self.route.iter().map(|r| r.cell).collect();
    }
}
