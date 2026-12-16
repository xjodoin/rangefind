//! Compare local shard layouts using fresh engines and cached repeats.
//! cargo run --release --features zstd-pages --example compare_formats -- cases.json base candidate...
use rangefind::{engine::Engine, transport::FileTransport};
use serde_json::{json, Value};
use std::{env, rc::Rc, time::Instant};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let cases: Vec<Value> =
        serde_json::from_slice(&std::fs::read(args.next().ok_or("expected cases")?)?)?;
    let paths: Vec<_> = args.collect();
    assert!(paths.len() >= 2);
    let rounds = env::var("ROUNDS").map_or(Ok(2), |s| s.parse::<usize>())?;
    assert!(rounds > 0 && !cases.is_empty());
    for (i, case) in cases.iter().enumerate() {
        let mut expected = None;
        for round in 0..rounds {
            for j in 0..paths.len() {
                let arm = (i + j + round) % paths.len();
                let path = std::fs::canonicalize(&paths[arm])?;
                let transport = Rc::new(FileTransport::new());
                let engine = Engine::open_blocking(
                    transport.clone(),
                    &format!("{}/", path.display()),
                    Default::default(),
                )?;
                for pass in 0..=2 {
                    let params = case["params"].clone();
                    let start = Instant::now();
                    let mut value =
                        engine.call_blocking(case["method"].as_str().ok_or("method")?, params)?;
                    let us = start.elapsed().as_secs_f64() * 1e6;
                    let stats = transport.stats();
                    if let Some(o) = value.as_object_mut() {
                        o.remove("stats");
                    }
                    let hits = value
                        .as_array()
                        .or_else(|| value["results"].as_array())
                        .or_else(|| value["suggestions"].as_array())
                        .map(Vec::len);
                    if let Some(ref baseline) = expected {
                        if baseline != &value {
                            return Err(format!(
                                "changed result on {} arm {arm} pass {pass}",
                                case["id"]
                            )
                            .into());
                        }
                    } else {
                        expected = Some(value);
                    }
                    println!(
                        "{}",
                        json!({"case":case["id"],"arm":arm,"pass":pass,"round":round,"us":us,"requests":stats.requests,"bytes":stats.bytes,"hits":hits})
                    );
                }
            }
        }
    }
    Ok(())
}
