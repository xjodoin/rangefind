//! One poll can contain both many requests for a pack and many ranges
//! within one request. Share six workers across both forms.
pub(super) use rangefind::host::http::window;
use rangefind::host::http::{pack_range, plan};
use serde_json::Value;
use std::{sync::Mutex, thread};

const WORKERS: usize = 6;

type Span = (u64, u64);
type Reply = Result<Vec<u8>, String>;
type Response = Result<Vec<Vec<u8>>, String>;

struct Job<'a> {
    url: String,
    range: Option<Span>,
    parts: Vec<(Span, &'a mut Reply)>,
}

impl Job<'_> {
    fn run(&mut self, read: &impl Fn(&str, Option<Span>) -> Reply) {
        let bytes = read(&self.url, self.range);
        if self.parts.len() == 1 {
            *self.parts[0].1 = bytes;
            return;
        }
        let (base, len) = self.range.expect("only ranges can merge");
        for &mut ((offset, length), ref mut reply) in &mut self.parts {
            **reply = match &bytes {
                Ok(data) if data.len() as u64 == len => {
                    let start = (offset - base) as usize;
                    Ok(data[start..start + length as usize].to_vec())
                }
                // Only retry range-specific failures. A timeout, rate limit
                // or missing pack must not trigger a new request per part.
                Err(e)
                    if !e.starts_with("Invalid Range response (416")
                        && !e.starts_with("Invalid Range response (413")
                        && e != "Unexpected read size" =>
                {
                    Err(e.clone())
                }
                _ => read(&self.url, Some((offset, length))),
            };
        }
    }
}

pub(super) fn batch(
    requests: &[Value],
    read: impl Fn(&str, Option<Span>) -> Reply + Sync,
) -> Vec<Response> {
    let mut replies: Vec<_> = requests
        .iter()
        .map(|r| {
            let n = r["ranges"].as_array().map_or(1, |v| v.len().max(1));
            vec![Err("Read failed".to_owned()); n]
        })
        .collect();
    let mut jobs = Vec::new();
    let mut remote = Vec::new();
    for (request, slots) in requests.iter().zip(&mut replies) {
        let url = request["url"].as_str().unwrap_or_default();
        let Some(ranges) = request["ranges"].as_array() else {
            slots[0] = Err("Missing ranges".into());
            continue;
        };
        if ranges.is_empty() {
            jobs.push(Job {
                url: url.into(),
                range: None,
                parts: vec![((0, 0), &mut slots[0])],
            });
            continue;
        }
        for (r, slot) in ranges.iter().zip(slots) {
            let Some(offset) = r[0].as_u64() else {
                *slot = Err("Invalid offset".into());
                continue;
            };
            let Some(len) = r[1].as_u64() else {
                *slot = Err("Invalid length".into());
                continue;
            };
            if let Some(pointer) = pack_range(url, offset, len) {
                remote.push((pointer, slot));
            } else {
                jobs.push(Job {
                    url: url.into(),
                    range: Some((offset, len)),
                    parts: vec![((offset, len), slot)],
                });
            }
        }
    }
    for group in plan(remote) {
        jobs.push(Job {
            url: group.pack.to_string(),
            range: Some((group.start, group.end - group.start)),
            parts: group
                .items
                .into_iter()
                .map(|(p, slot)| ((p.offset, p.length), slot))
                .collect(),
        });
    }
    let workers = jobs.len().min(WORKERS);
    let queue = Mutex::new(jobs.into_iter());
    let drain = || loop {
        let Some(mut job) = queue.lock().unwrap().next() else {
            break;
        };
        // Preserve the host's read error on a failed worker, even when
        // this is the calling thread. Unfilled slots start as errors.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job.run(&read)));
    };
    thread::scope(|scope| {
        for _ in 1..workers {
            // A worker allocation failure just reduces parallelism.
            let _ = thread::Builder::new().spawn_scoped(scope, drain);
        }
        drain();
    });
    drop(queue);
    replies
        .into_iter()
        .map(|parts| parts.into_iter().collect())
        .collect()
}

#[cfg(test)]
mod tests;
