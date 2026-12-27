//! Async HTTP/2 range coalescing. One poll can contain both many requests
//! for a pack and many ranges within one request. Multiplex up to six
//! concurrent flights on the shared Tokio runtime with zero OS thread spawns.
use crate::io::{self, CancelToken, CANCELLED_ERR};
use futures::stream::{self, StreamExt};
pub(super) use rangefind::host::http::window;
use rangefind::host::http::{pack_range, plan};
use serde_json::Value;
use std::future::Future;

const WORKERS: usize = 6;

type Span = (u64, u64);
type Reply = Result<Vec<u8>, String>;
type Response = Result<Vec<Vec<u8>>, String>;

struct Job {
    url: String,
    range: Option<Span>,
    // (req_idx, part_idx, offset, length)
    parts: Vec<(usize, usize, u64, u64)>,
}

fn prepare(requests: &[Value]) -> (Vec<Vec<Reply>>, Vec<Job>) {
    let mut replies: Vec<Vec<Reply>> = requests
        .iter()
        .map(|r| {
            let n = r["ranges"].as_array().map_or(1, |v| v.len().max(1));
            vec![Err("Read failed".to_owned()); n]
        })
        .collect();
    let mut jobs = Vec::new();
    let mut remote = Vec::new();
    for (req_idx, (request, slots)) in requests.iter().zip(&mut replies).enumerate() {
        let url = request["url"].as_str().unwrap_or_default();
        let Some(ranges) = request["ranges"].as_array() else {
            slots[0] = Err("Missing ranges".into());
            continue;
        };
        if ranges.is_empty() {
            jobs.push(Job {
                url: url.into(),
                range: None,
                parts: vec![(req_idx, 0, 0, 0)],
            });
            continue;
        }
        for (part_idx, (r, slot)) in ranges.iter().zip(slots).enumerate() {
            let Some(offset) = r[0].as_u64() else {
                *slot = Err("Invalid offset".into());
                continue;
            };
            let Some(len) = r[1].as_u64() else {
                *slot = Err("Invalid length".into());
                continue;
            };
            if let Some(pointer) = pack_range(url, offset, len) {
                remote.push((pointer, (req_idx, part_idx)));
            } else {
                jobs.push(Job {
                    url: url.into(),
                    range: Some((offset, len)),
                    parts: vec![(req_idx, part_idx, offset, len)],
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
                .map(|(p, (req_idx, part_idx))| (req_idx, part_idx, p.offset, p.length))
                .collect(),
        });
    }
    (replies, jobs)
}

fn should_retry_part(err: &str) -> bool {
    err.starts_with("Invalid Range response (416")
        || err.starts_with("Invalid Range response (413")
        || err == "Unexpected read size"
}

pub(super) async fn batch_async<F, Fut>(
    requests: &[Value],
    read: F,
    cancel: Option<&CancelToken>,
) -> Vec<Response>
where
    F: Fn(String, Option<Span>) -> Fut + Sync,
    Fut: Future<Output = Reply>,
{
    let (mut replies, jobs) = prepare(requests);
    let results: Vec<(Vec<(usize, usize)>, Vec<Reply>)> = stream::iter(jobs)
        .map(|job| {
            let read = &read;
            async move {
                if cancel.is_some_and(CancelToken::is_cancelled) {
                    let slots = job.parts.iter().map(|&(r, p, _, _)| (r, p)).collect();
                    let vals = vec![Err(CANCELLED_ERR.to_owned()); job.parts.len()];
                    return (slots, vals);
                }
                if job.parts.len() == 1 {
                    let (r, p, _, _) = job.parts[0];
                    let bytes = read(job.url, job.range).await;
                    return (vec![(r, p)], vec![bytes]);
                }
                let bytes = read(job.url.clone(), job.range).await;
                let (base, len) = job.range.expect("only ranges can merge");
                let mut slots = Vec::with_capacity(job.parts.len());
                let mut vals = Vec::with_capacity(job.parts.len());
                for (r, p, offset, length) in job.parts {
                    slots.push((r, p));
                    let part = match &bytes {
                        Ok(data) if data.len() as u64 == len => {
                            let start = (offset - base) as usize;
                            Ok(data[start..start + length as usize].to_vec())
                        }
                        Err(e) if !should_retry_part(e) => Err(e.clone()),
                        _ => read(job.url.clone(), Some((offset, length))).await,
                    };
                    vals.push(part);
                }
                (slots, vals)
            }
        })
        .buffer_unordered(WORKERS)
        .collect()
        .await;
    for (slots, vals) in results {
        for ((r, p), v) in slots.into_iter().zip(vals) {
            replies[r][p] = v;
        }
    }
    replies
        .into_iter()
        .map(|parts| parts.into_iter().collect())
        .collect()
}

#[cfg(test)]
pub(super) fn batch(
    requests: &[Value],
    read: impl Fn(&str, Option<Span>) -> Reply + Sync,
) -> Vec<Response> {
    io::block_on(batch_async(
        requests,
        |url, span| {
            let res = read(&url, span);
            async move { res }
        },
        None,
    ))
}

#[allow(dead_code)]
pub(super) fn batch_blocking(
    requests: &[Value],
    read: impl Fn(&str, Option<Span>) -> Reply + Sync,
) -> Vec<Response> {
    io::block_on(batch_async(
        requests,
        |url, span| {
            let res = read(&url, span);
            async move { res }
        },
        None,
    ))
}

#[cfg(test)]
mod tests;
