use rangefind::{
    engine::{Engine, EngineOptions},
    transport::FileTransport,
};
use rangefind_build::{build, Config};
use serde_json::{json, Value};
use std::{fs, io::Write, path::Path, process::Command, rc::Rc};

fn engine(path: &Path) -> Engine {
    Engine::open_blocking(
        Rc::new(FileTransport::new()),
        &format!("{}/", path.canonicalize().unwrap().display()),
        EngineOptions::default(),
    )
    .unwrap()
}
fn query(client: &Engine, params: Value) -> Vec<String> {
    let result = client.call_blocking("search", params).unwrap();
    result["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|doc| doc["id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn basic_cli_build_uses_real_engine_for_filtered_queries() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("public/search");
    let basic = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/basic");
    let built = Command::new(env!("CARGO_BIN_EXE_rangefind-build"))
        .arg("--input")
        .arg(basic.join("docs.jsonl"))
        .arg("--output")
        .arg(&out)
        .arg("--config")
        .arg(basic.join("rangefind.config.json"))
        .output()
        .unwrap();
    assert!(
        built.status.success(),
        "{}",
        String::from_utf8_lossy(&built.stderr)
    );
    let client = engine(&out);
    assert_eq!(query(&client, json!({"q":"static search"}))[0], "1");
    assert_eq!(
        query(
            &client,
            json!({"q":"","filters":{"facets":{"tags":["range"]}}})
        ),
        ["1", "2", "3"]
    );
    assert_eq!(
        query(
            &client,
            json!({"q":"static search","filters":{"booleans":{"featured":false}}})
        ),
        ["5"]
    );
    assert_eq!(
        query(
            &client,
            json!({"q":"","filters":{"numbers":{"published":{"min":"2026-01-01","max":"2026-02-28"}}}})
        ),
        ["1", "2"]
    );
    assert_eq!(
        query(
            &client,
            json!({"q":"","sort":{"field":"temperature","order":"asc"}})
        ),
        ["3", "2", "1", "4", "5"]
    );
}

#[test]
fn site_embeddings_suggestions_and_custom_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("index");
    let input = tmp.path().join("site.gz");
    let mut gzip = flate2::write::GzEncoder::new(
        fs::File::create(&input).unwrap(),
        flate2::Compression::fast(),
    );
    let docs = [
        ("Café Range", "café guide"),
        ("Range Café", "sample"),
        ("Café Range", "third"),
    ];
    for (n, (title, body)) in docs.iter().enumerate() {
        let mut v = vec![0.; 384];
        v[n] = 1.;
        writeln!(gzip,"{}",json!({"url":format!("/docs/{n}"),"meta":{"title":title},"body":body,"embedding":v,"private":"hide"})).unwrap();
    }
    gzip.finish().unwrap();
    let cfg=serde_json::from_value(json!({
        "fields":[{"name":"title","path":"meta.title","phrase":true},{"name":"body"}],
        "display":["url","title","body","id"],"vectors":[{"name":"embedding","path":"embedding","dims":384}],
        "packBytes":500
    })).unwrap();
    build(&input, &out, &cfg).unwrap();
    let client = engine(&out);
    assert_eq!(query(&client, json!({"q":"range cafe"}))[0], "/docs/1");
    let suggestions = client
        .call_blocking("suggest", json!({"q":"caf","hydrate":true}))
        .unwrap();
    let first = &suggestions["suggestions"][0];
    assert_eq!(first["text"], "Café Range");
    assert_eq!(first["count"], 2);
    assert_eq!(first["results"].as_array().unwrap().len(), 2);
    assert_eq!(first["result"]["id"], "/docs/0");
    let mut probe = vec![0.; 384];
    probe[2] = 1.;
    for refine in [true, false] {
        let found = client
            .call_blocking(
                "vectorSearch",
                json!({"field":"embedding","vector":probe,"refine":refine,"k":1}),
            )
            .unwrap();
        let best = &found["results"][0];
        assert_eq!(best["id"], "/docs/2");
        assert_eq!(best["body"], "third");
        assert!(best.get("private").is_none() && best.get("embedding").is_none());
    }
}

#[test]
fn multiblock_postings_and_sparse_facets_across_packs() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("many");
    let out = tmp.path().join("index");
    let mut file = fs::File::create(&input).unwrap();
    for i in 0..512 {
        let tags = if i % 4 == 1 {
            json!([])
        } else {
            json!([format!("tag-{i}"), "common", "common"])
        };
        writeln!(
            file,
            "{}",
            json!({"id":i,"title":format!("Region number {i}"),"tags":tags,
            "score":if i%4==1{Value::Null}else{json!(i as f64*0.5)}})
        )
        .unwrap();
    }
    drop(file);
    let cfg=serde_json::from_value(json!({"facets":[{"name":"tags"}],"numbers":[{"name":"score","type":"double"}],"docValueChunkSize":31,
        "baseShardDepth":2,"targetShardPostings":8,"packBytes":1024})).unwrap();
    let manifest = build(&input, &out, &cfg).unwrap();
    assert!(manifest["docs"]["packs"].as_u64().unwrap() > 1);
    let client = engine(&out);
    assert_eq!(
        query(
            &client,
            json!({"q":"region","filters":{"facets":{"tags":["tag-510"]}}})
        ),
        ["510"]
    );
    assert_eq!(
        query(
            &client,
            json!({"q":"","filters":{"numbers":{"score":{"min":254.5}}}})
        ),
        ["510", "511"]
    );
}

#[test]
fn validation_never_replaces_an_existing_output() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("input");
    let out = tmp.path().join("index");
    fs::write(&input, "{\"id\":1}\n{\"id\":\"1\"}\n").unwrap();
    assert!(build(&input, &out, &Config::default()).is_err());
    assert!(!out.exists());
    fs::write(&input, "{\"id\":1,\"embedding\":[0,0]}").unwrap();
    let cfg = serde_json::from_value(json!({"vectors":[{"name":"embedding","dims":2}]})).unwrap();
    assert!(build(&input, &out, &cfg).is_err());
    assert!(!out.exists());
    fs::create_dir(&out).unwrap();
    fs::write(out.join("manifest.json"), "unchanged").unwrap();
    assert!(build(&input, &out, &Config::default()).is_err());
    assert_eq!(
        fs::read_to_string(out.join("manifest.json")).unwrap(),
        "unchanged"
    );
}

#[test]
fn bilingual_search_retries_only_when_the_primary_terms_do_not_cooccur() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("articles");
    fs::write(
        &input,
        concat!(
        "{\"id\":1,\"title\":\"Radio France\",\"body\":\"La radio et les nouvelles de Paris\"}\n",
        "{\"id\":2,\"title\":\"France\",\"body\":\"The history of the country\"}\n",
        "{\"id\":3,\"title\":\"Radio\",\"body\":\"The history of broadcasting\"}\n"
    ),
    )
    .unwrap();
    for enabled in [false, true] {
        let out = tmp.path().join(enabled.to_string());
        let cfg = Config {
            browser_text: enabled,
            ..Config::default()
        };
        let manifest = build(&input, &out, &cfg).unwrap();
        assert_eq!(manifest.get("browserText").is_some(), enabled);
        let client = engine(&out);
        assert_eq!(query(&client, json!({"q":"Radio France"})), ["1"]);
        assert_eq!(
            client
                .call_blocking("count", json!({"q":"Radio France"}))
                .unwrap()["total"],
            1
        );
        assert!(query(&client, json!({"q":"Paris broadcasting","typo":false})).is_empty());
    }
}
