//! Replays source-derived labels locally. The report omits queries and IDs.
use rangefind::{
    engine::{Engine, EngineOptions},
    transport::FileTransport,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{env, rc::Rc, time::Instant};
fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let tests: Vec<Value> =
        serde_json::from_slice(&std::fs::read(args.next().ok_or("labels file")?)?)?;
    let base = std::fs::canonicalize(args.next().ok_or("shard path")?)?;
    let rank = env::var("RANK").as_deref() == Ok("1");
    let baseline = env::var("BASELINE").as_deref() == Ok("1");
    let io = Rc::new(FileTransport::new());
    let engine = Engine::open_blocking(
        io.clone(),
        &format!("{}/", base.display()),
        EngineOptions::from_json(
            json!({"geoAddressCandidates":!baseline,"cacheBudgetBytes":67108864}),
        ),
    )?;
    let mut total = 0usize;
    let mut mrr_sum = 0.0f64;
    let mut ndcg10_sum = 0.0f64;
    let mut recall1 = 0usize;
    let mut recall5 = 0usize;
    let mut recall10 = 0usize;
    let mut latencies_us = Vec::with_capacity(tests.len());
    for (i, mut test) in tests.into_iter().enumerate() {
        if rank && test["method"] == "osm.search" {
            test["params"]["placeRanking"] = json!(true);
        }
        let params = test["params"].take();
        let before = io.stats();
        let start = Instant::now();
        let mut result = engine.call_blocking(test["method"].as_str().ok_or("method")?, params)?;
        let us = start.elapsed().as_secs_f64() * 1e6;
        let after = io.stats();
        let ids: Vec<_> = result["results"]
            .as_array()
            .ok_or("results")?
            .iter()
            .map(|row| &row["id"])
            .collect();
        let pos = ids
            .iter()
            .position(|&id| id == &test["expected"])
            .map_or(0, |n| n + 1);
        total += 1;
        latencies_us.push(us);
        if pos > 0 {
            mrr_sum += 1.0 / (pos as f64);
            if pos == 1 {
                recall1 += 1;
            }
            if pos <= 5 {
                recall5 += 1;
            }
            if pos <= 10 {
                recall10 += 1;
                ndcg10_sum += 1.0 / ((pos as f64) + 1.0).log2();
            }
        }
        let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&ids)?));
        let hits = ids.len();
        result.as_object_mut().ok_or("response")?.remove("stats");
        let full = format!("{:x}", Sha256::digest(serde_json::to_vec(&result)?));
        println!(
            "{}",
            json!({"i":i,"kind":test["kind"],"hits":hits,"rank":pos,"digest":digest,"response":full,"us":us,"bytes":after.bytes-before.bytes,"requests":after.requests-before.requests})
        );
    }
    latencies_us.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let denom = total.max(1) as f64;
    println!(
        "{}",
        json!({
            "summary": true,
            "cases": total,
            "mrr": mrr_sum / denom,
            "ndcg10": ndcg10_sum / denom,
            "recall1": recall1 as f64 / denom,
            "recall5": recall5 as f64 / denom,
            "recall10": recall10 as f64 / denom,
            "latency_us": {
                "p50": percentile(&latencies_us, 0.5),
                "p95": percentile(&latencies_us, 0.95),
                "p99": percentile(&latencies_us, 0.99),
                "max": percentile(&latencies_us, 1.0)
            }
        })
    );
    Ok(())
}
