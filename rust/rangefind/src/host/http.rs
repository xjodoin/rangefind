//! HTTP pack read policy shared by native workers and the browser.
use crate::pointer::{group_ranges, Pointer, RangeGroup, RangePlan};
use serde_json::Value;

const MIN_WINDOW: usize = 6;
const PLAN: RangePlan = RangePlan::new(4096., 4096., 1.2).with_max_merged(256. * 1024.);

// Larger windows let a free worker start the next sparse read instead of
// waiting for the slowest transfer in every wave. Preserve the old window
// for whole files or heavy batches with an unknown or large footprint.
pub fn window(requests: &[Value]) -> usize {
    let mut budget = 2 * 1024 * 1024u64;
    let mut count = 0;
    for req in requests.iter().take(32) {
        let Some(ranges) = req["ranges"].as_array().filter(|rs| !rs.is_empty()) else {
            break;
        };
        let Some(left) = ranges
            .iter()
            .try_fold(budget, |n, r| n.checked_sub(r[1].as_u64()?))
        else {
            break;
        };
        budget = left;
        count += 1;
    }
    count.max(MIN_WINDOW).min(requests.len())
}

/// Keep files, empty ranges and numbers outside JavaScript's exact integer
/// range out of the shared HTTP planner on both hosts.
pub fn pack_range(url: &str, offset: u64, length: u64) -> Option<Pointer> {
    if (url.starts_with("https://") || url.starts_with("http://"))
        && length > 0
        && offset.checked_add(length)? < (1 << 53)
    {
        Some(Pointer::new(url, offset, length))
    } else {
        None
    }
}

pub fn plan<T>(ranges: Vec<(Pointer, T)>) -> Vec<RangeGroup<T>> {
    group_ranges(ranges, &PLAN)
}

/// Extend only merged [offset, length] pairs with [shared offset, shared length].
/// Request ids, reply order and polling granularity stay unchanged.
pub(crate) fn annotate(mut requests: &mut [Value]) {
    while !requests.is_empty() {
        let (batch, rest) = requests.split_at_mut(window(requests));
        requests = rest;
        let mut spans = Vec::new();
        for (i, request) in batch.iter().enumerate() {
            let Some(url) = request["url"].as_str() else {
                continue;
            };
            let Some(ranges) = request["ranges"].as_array() else {
                continue;
            };
            for (j, range) in ranges.iter().enumerate() {
                let (Some(start), Some(len)) = (range[0].as_u64(), range[1].as_u64()) else {
                    continue;
                };
                if let Some(pointer) = pack_range(url, start, len) {
                    spans.push((pointer, (i, j)));
                }
            }
        }
        if spans.len() < 2 {
            continue;
        }
        for group in plan(spans) {
            if group.items.len() < 2 {
                continue;
            }
            for (_, (i, j)) in group.items {
                if let Some(range) = batch[i]["ranges"][j].as_array_mut() {
                    range.extend([
                        Value::from(group.start),
                        Value::from(group.end - group.start),
                    ]);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_safe_same_pack_ranges_share_a_span() {
        let mut batch = [
            json!({"url":"https://a/x","ranges":[[11,5],[0,5],[0,5],[8192,10]]}),
            json!({"url":"https://a/x","ranges":[[4,6],[0,0],[u64::MAX,1]]}),
            json!({"url":"https://b/x","ranges":[[0,5]]}),
            json!({"url":"file:///x","ranges":[[0,5],[5,5]]}),
            json!({"url":"http://b/x","ranges":[[0,1],[4,1]]}),
            json!({"url":"https://a/x","ranges":[]}),
        ];
        let before = batch.clone();
        annotate(&mut batch);
        assert_eq!(
            batch[0]["ranges"],
            json!([[11, 5, 0, 16], [0, 5, 0, 16], [0, 5, 0, 16], [8192, 10]])
        );
        assert_eq!(
            batch[1]["ranges"],
            json!([[4, 6, 0, 16], [0, 0], [u64::MAX, 1]])
        );
        assert_eq!(batch[2..], before[2..]);
    }
}
