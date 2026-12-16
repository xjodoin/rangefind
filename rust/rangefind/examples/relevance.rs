//! Replays source-derived labels locally. The report omits queries and IDs.
use rangefind::{
    engine::{Engine, EngineOptions},
    transport::FileTransport,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{env, rc::Rc, time::Instant};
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
        let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&ids)?));
        let hits = ids.len();
        result.as_object_mut().ok_or("response")?.remove("stats");
        let full = format!("{:x}", Sha256::digest(serde_json::to_vec(&result)?));
        println!(
            "{}",
            json!({"i":i,"kind":test["kind"],"hits":hits,"rank":pos,"digest":digest,"response":full,"us":us,"bytes":after.bytes-before.bytes,"requests":after.requests-before.requests})
        );
    }
    Ok(())
}
