use flate2::read::GzDecoder;
use rangefind::{
    codec::{
        doc_pages::DOC_PAGE_V4_ENCODING,
        filter_bitmap::{parse_filter_bitmap, FILTER_BITMAP_V3_FORMAT},
        postings::POSTING_SEGMENT_V7_FORMAT,
    },
    engine::{io::inflate, Engine, EngineOptions},
    transport::FileTransport,
    typo::{parse_typo_index_v2, TYPO_INDEX_V2_FORMAT},
    util::bytes::hex,
    vector::{parse_vector_root, VECTOR_CLUSTER_PAGE_V2_FORMAT, VECTOR_ROOT_V2_FORMAT},
};
use rangefind_build::{build, build_polygons, Config, PolygonBuildOptions, PolygonInput};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    path::Path,
    process::Command,
    rc::Rc,
};

fn open_engine(path: &Path) -> Engine {
    Engine::open_blocking(
        Rc::new(FileTransport::new()),
        &format!("{}/", path.canonicalize().unwrap().display()),
        EngineOptions::default(),
    )
    .unwrap()
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> usize {
    let mut val = 0usize;
    let mut shift = 0usize;
    loop {
        let b = bytes[*pos];
        *pos += 1;
        val |= ((b & 0x7f) as usize) << shift;
        if b < 0x80 {
            return val;
        }
        shift += 7;
    }
}

fn decode_rfbt_v3(raw: &[u8]) -> (Vec<(String, usize, usize)>, Vec<(String, usize, Vec<(u32, u32)>)>) {
    assert_eq!(&raw[..5], b"RFBT\x03");
    let flags = raw[5];
    assert_eq!(flags, 0x01, "expected flags=0x01");
    let mut pos = 6;

    let word_count = read_varint(raw, &mut pos);
    let mut words = Vec::with_capacity(word_count);
    let mut prev = Vec::<u8>::new();
    for _ in 0..word_count {
        let shared = read_varint(raw, &mut pos);
        let slen = read_varint(raw, &mut pos);
        let mut full = prev[..shared].to_vec();
        full.extend_from_slice(&raw[pos..pos + slen]);
        pos += slen;
        let en = read_varint(raw, &mut pos);
        let fr = read_varint(raw, &mut pos);
        prev = full.clone();
        words.push((String::from_utf8(full).unwrap(), en, fr));
    }

    let term_count = read_varint(raw, &mut pos);
    let mut meta = Vec::with_capacity(term_count);
    prev.clear();
    for _ in 0..term_count {
        let shared = read_varint(raw, &mut pos);
        let slen = read_varint(raw, &mut pos);
        let mut full = prev[..shared].to_vec();
        full.extend_from_slice(&raw[pos..pos + slen]);
        pos += slen;
        let max_impact = read_varint(raw, &mut pos);
        let df = read_varint(raw, &mut pos);
        let p_len = read_varint(raw, &mut pos);
        prev = full.clone();
        meta.push((String::from_utf8(full).unwrap(), max_impact, df, p_len));
    }

    let mut terms = Vec::with_capacity(term_count);
    for (term, max_imp, df, p_len) in meta {
        let end = pos + p_len;
        let mut prev_doc = 0u32;
        let mut postings = Vec::with_capacity(df);
        let mut observed_max = 0u32;
        for _ in 0..df {
            let delta = read_varint(raw, &mut pos) as u32;
            let imp = read_varint(raw, &mut pos) as u32;
            prev_doc += delta;
            observed_max = observed_max.max(imp);
            postings.push((prev_doc, imp));
        }
        assert_eq!(pos, end, "posting byte length mismatch for {term}");
        assert_eq!(observed_max as usize, max_imp, "max_impact mismatch for {term}");
        terms.push((term, max_imp, postings));
    }
    assert_eq!(pos, raw.len(), "trailing bytes in RFBT v3");
    (words, terms)
}

#[test]
fn v2_doc_pages_zstd_dict_v7_postings_typo_roaring_and_rfbt_v3() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("corpus.jsonl");
    let out = tmp.path().join("idx");
    let mut f = fs::File::create(&input).unwrap();
    for i in 0..320 {
        let cat = if i % 2 == 0 { "science" } else { "history" };
        let body = format!(
            "Document {i} explores static search engines, compression dictionaries, \
             café éclair résumé, and range-packed binary layouts in Montréal. repeated text repeated text."
        );
        writeln!(
            f,
            "{}",
            json!({
                "id": format!("d{i}"),
                "url": format!("/docs/{i}"),
                "title": format!("Rangefind Guide {i}"),
                "body": body,
                "category": cat,
                "featured": i % 3 == 0,
                "rank": i as i64,
                "big_id": (1i64 << 54) + i as i64
            })
        )
        .unwrap();
    }
    drop(f);

    // Non-empty analysis object must NOT disable bilingual / RFBT v3!
    let cfg: Config = serde_json::from_value(json!({
        "analysis": { "languages": ["en", "fr"] },
        "facets": [{ "name": "category" }],
        "booleans": [{ "name": "featured" }],
        "numbers": [
            { "name": "rank", "type": "int" },
            { "name": "big_id", "type": "long" }
        ]
    }))
    .unwrap();

    let manifest = build(&input, &out, &cfg).unwrap();

    // 1. RFPC v4: gzipped when browserText is enabled (for zero-WASM compactReader),
    //    and Zstd + trained dictionary when browserText is false.
    assert_eq!(manifest["docs"]["pages"]["encoding"], DOC_PAGE_V4_ENCODING);
    assert_eq!(manifest["docs"]["pages"]["compression"], "gzip");
    let zstd_out = tmp.path().join("index-zstd");
    let zstd_cfg: Config = serde_json::from_value(json!({
        "analysis": { "languages": ["en", "fr"] },
        "browserText": false,
        "facets": [{ "name": "category" }],
        "booleans": [{ "name": "featured" }],
        "numbers": [
            { "name": "rank", "type": "int" },
            { "name": "big_id", "type": "long" }
        ]
    }))
    .unwrap();
    let zstd_manifest = build(&input, &zstd_out, &zstd_cfg).unwrap();
    assert_eq!(zstd_manifest["docs"]["pages"]["encoding"], DOC_PAGE_V4_ENCODING);
    assert_eq!(zstd_manifest["docs"]["pages"]["compression"], "zstd-dict-v1");
    let dict_file = zstd_manifest["docs"]["pages"]["dictionary_file"]
        .as_str()
        .expect("expected trained Zstd dictionary for 96 docs");
    assert!(zstd_out.join(dict_file).exists());

    // 2. rfsegpost-v7.
    assert_eq!(manifest["stats"]["posting_segment_format"], POSTING_SEGMENT_V7_FORMAT);

    // 3. rftypo-v2 SymSpell index round-trip.
    assert_eq!(manifest["search"]["typo"]["format"], TYPO_INDEX_V2_FORMAT);
    let typo_file = manifest["search"]["typo"]["file"].as_str().unwrap();
    let typo_raw = inflate(&fs::read(out.join(typo_file)).unwrap()).unwrap();
    let typo_idx = parse_typo_index_v2(typo_raw).unwrap();
    let hits = typo_idx.lookup("rangfind", 2, 10);
    assert!(
        hits.iter().any(|h| h.term == "rangefind"),
        "expected rangefind typo hit, got {:?}",
        hits
    );

    // 4. RFBM v3 Roaring filter bitmaps.
    assert_eq!(manifest["features"]["filterBitmaps"], true);
    let bm_manifest_path = manifest["lazy_manifests"]["filter_bitmaps"].as_str().unwrap();
    let bm_manifest: Value =
        serde_json::from_slice(&inflate(&fs::read(out.join(bm_manifest_path)).unwrap()).unwrap())
            .unwrap();
    let sci_ptr = &bm_manifest["fields"]["category"]["values"]["1"];
    let pack = sci_ptr["pack"].as_str().unwrap();
    let off = sci_ptr["offset"].as_u64().unwrap() as usize;
    let len = sci_ptr["length"].as_u64().unwrap() as usize;
    let pack_bytes = fs::read(out.join("filter-bitmaps/packs").join(pack)).unwrap();
    let bm_raw = inflate(&pack_bytes[off..off + len]).unwrap();
    let bm = parse_filter_bitmap(bm_raw).unwrap();
    assert_eq!(bm.format(), FILTER_BITMAP_V3_FORMAT);
    assert!(bm.has(0) && !bm.has(1) && bm.has(2));

    // 5. rfdvm-v2 lazy manifest (and gzip+SHA-256 doc_values for browserText zero-WASM filtering).
    assert_eq!(manifest["doc_values"]["compression"], "gzip");
    assert_eq!(manifest["doc_values"]["format"], "rfdocvalues-v2");
    assert!(manifest["lazy_manifests"]["doc_values_v2"].is_string());

    // 6. RFBT v3 compact browser buckets round-trip + SHA-256 verification.
    assert_eq!(manifest["browserText"]["version"], 3);
    let buckets = manifest["browserText"]["buckets"].as_array().unwrap();
    assert!(!buckets.is_empty());
    let mut saw_rangefind = false;
    for b in buckets {
        let file = b["file"].as_str().unwrap();
        let expected_sha = b["sha256"].as_str().unwrap();
        let encoding = b["encoding"].as_str().unwrap();
        let stored = fs::read(out.join(file)).unwrap();
        let actual_sha = hex(&Sha256::digest(&stored));
        assert_eq!(actual_sha, expected_sha);
        let raw = if encoding == "gzip" {
            let mut dec = GzDecoder::new(&stored[..]);
            let mut buf = Vec::new();
            dec.read_to_end(&mut buf).unwrap();
            buf
        } else {
            stored
        };
        let (words, terms) = decode_rfbt_v3(&raw);
        for (_, en, fr) in &words {
            assert!(*en <= terms.len());
            assert!(*fr <= terms.len());
        }
        for (term, _, postings) in &terms {
            if term == "rangefind" && !postings.is_empty() {
                saw_rangefind = true;
                assert_eq!(postings.len(), 320);
            }
            for w in postings.windows(2) {
                assert!(w[1].0 > w[0].0, "postings must be strictly ascending");
            }
        }
    }
    assert!(saw_rangefind, "expected 'rangefind' term inside RFBT v3 buckets");

    // 7. End-to-end Engine queries (lexical BMW v7, selective v4 hydration, Roaring filter, sort tree, big_id).
    let client = open_engine(&out);
    let res = client
        .call_blocking(
            "search",
            json!({"q": "montreal", "filters": {"facets": {"category": ["science"]}, "booleans": {"featured": true}}}),
        )
        .unwrap();
    let results = res["results"].as_array().unwrap();
    assert_eq!(results.len(), 10);
    for r in results {
        assert_eq!(r["category"], "science");
        assert_eq!(r["featured"], true);
    }
    let sorted = client
        .call_blocking("search", json!({"q": "", "sort": {"field": "rank", "order": "desc"}, "size": 3}))
        .unwrap();
    let ids: Vec<&str> = sorted["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["d319", "d318", "d317"]);

    // Verify lossless big_id range filter (> 2^53).
    let big_res = client
        .call_blocking(
            "search",
            json!({"q": "", "filters": {"numbers": {"big_id": {"min": (1i64 << 54) + 318}}}}),
        )
        .unwrap();
    assert_eq!(big_res["total"], 2);
}

#[test]
fn vectors_v2_multicluster_ivf_sq4_and_int8_coalesced() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("vecs.jsonl");
    let mut f = fs::File::create(&input).unwrap();
    let dims = 64usize;
    for i in 0..160 {
        let cluster = i / 20;
        let mut v = vec![0.0f32; dims];
        v[(cluster * 7) % dims] = 1.0;
        v[(cluster * 7 + 1) % dims] = 0.25 + (i % 20) as f32 * 0.01;
        v[i % dims] += 0.25;
        writeln!(
            f,
            "{}",
            json!({
                "id": format!("v{i}"),
                "title": format!("Vec {i}"),
                "emb": v
            })
        )
        .unwrap();
    }
    drop(f);

    let mut pack_sizes = std::collections::HashMap::new();
    for (enc, inline_refine) in [("int8", false), ("sq4", false), ("sq6", false), ("sq4", true)] {
        let out = tmp.path().join(format!("idx-{enc}-{inline_refine}"));
        let cfg: Config = serde_json::from_value(json!({
            "vectors": [{
                "name": "emb",
                "dims": dims,
                "encoding": enc,
                "clusters": 8,
                "inlineRefine": inline_refine
            }]
        }))
        .unwrap();
        let manifest = build(&input, &out, &cfg).unwrap();
        let vmeta = &manifest["vectors"]["fields"]["emb"];
        assert_eq!(vmeta["format"], VECTOR_ROOT_V2_FORMAT);
        assert_eq!(vmeta["page_format"], VECTOR_CLUSTER_PAGE_V2_FORMAT);
        assert_eq!(vmeta["clusters"], 8);
        assert_eq!(vmeta["coalescedRefine"], inline_refine);
        let expect_residual = enc == "sq4" || enc == "sq6";
        assert_eq!(vmeta["residualCodes"], expect_residual);
        assert!(!out.join("vectors/0/refine").exists(), "no duplicate refine dir");

        let root_file = vmeta["directory"]["file"].as_str().unwrap();
        let root_bytes = inflate(&fs::read(out.join(root_file)).unwrap()).unwrap();
        let root = parse_vector_root(&root_bytes).unwrap();
        assert_eq!(root.coalesced_refine, inline_refine);
        assert_eq!(root.cluster_count, 8);

        let logical_bytes: u64 = root
            .clusters
            .iter()
            .map(|c| c.pointer.logical_length.unwrap_or(0))
            .sum();
        pack_sizes.insert((enc, inline_refine), logical_bytes);

        let client = open_engine(&out);
        let mut probe = vec![0.0f32; dims];
        probe[(5 * 7) % dims] = 1.0;
        probe[(5 * 7 + 1) % dims] = 0.35;
        probe[110 % dims] += 0.25;
        let res = client
            .call_blocking(
                "vectorSearch",
                json!({"field": "emb", "vector": probe, "k": 5, "nprobe": 4, "refine": true}),
            )
            .unwrap();
        let top_id = res["results"][0]["id"].as_str().unwrap();
        assert_eq!(top_id, "v110", "failed exact hit for {enc} inline={inline_refine}");
        assert_eq!(res["stats"]["vectorCoalescedRefine"], inline_refine);
        assert_eq!(res["stats"]["vectorRefineFetchGroups"], 0);
    }
    assert!(
        pack_sizes[&("sq4", false)] < pack_sizes[&("sq6", false)],
        "expected sq4 ({}) to be smaller than sq6 ({})",
        pack_sizes[&("sq4", false)],
        pack_sizes[&("sq6", false)]
    );
    assert!(
        pack_sizes[&("sq6", false)] < pack_sizes[&("int8", false)],
        "expected sq6 ({}) to be smaller than int8 ({})",
        pack_sizes[&("sq6", false)],
        pack_sizes[&("int8", false)]
    );
    assert!(
        pack_sizes[&("sq4", false)] < pack_sizes[&("sq4", true)],
        "expected sq4 without inlineRefine ({}) to be smaller than sq4 with inlineRefine ({})",
        pack_sizes[&("sq4", false)],
        pack_sizes[&("sq4", true)]
    );
}

#[test]
fn typo_falls_back_to_main_index_and_handles_stemmed_mid_swap() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("typo.jsonl");
    let out = tmp.path().join("idx");
    let mut f = fs::File::create(&input).unwrap();
    // 1 rare doc containing unique proper noun "verhaegen" + stemmed French word "roulettes".
    writeln!(
        f,
        "{}",
        json!({
            "id": "rare-1",
            "url": "/rare-1",
            "title": "Fernand Verhaegen et patinage à roulettes",
            "body": "Exposition dédiée à Fernand Verhaegen et au patinage à roulettes."
        })
    )
    .unwrap();
    // Add 30 filler docs so the corpus exceeds trivial size while keeping "verhaegen" rare.
    for i in 0..30 {
        writeln!(
            f,
            "{}",
            json!({
                "id": format!("fill-{i}"),
                "url": format!("/fill-{i}"),
                "title": format!("Article ordinaire {i}"),
                "body": "Texte courant sur la science et la musique classique."
            })
        )
        .unwrap();
    }
    drop(f);

    let cfg: Config = serde_json::from_value(json!({
        "analysis": { "languages": ["fr"] }
    }))
    .unwrap();
    let manifest = build(&input, &out, &cfg).unwrap();
    // Single-language French index must emit RFBT v3 + compact manifest.min.json hashes!
    assert_eq!(manifest["browserText"]["version"], 3);
    assert_eq!(manifest["browserText"]["languages"], json!(["fr"]));
    let min_manifest: Value = serde_json::from_slice(&fs::read(out.join("manifest.min.json")).unwrap()).unwrap();
    assert!(min_manifest["browserText"]["hashes"].is_array());
    assert!(min_manifest["browserText"].get("buckets").is_none());

    // Stemmed mid-word transposition: "rouelttes" -> matches "roulett" stem.
    let client = open_engine(&out);
    let res = client
        .call_blocking("search", json!({"q": "patinage rouelttes", "size": 5}))
        .unwrap();
    assert_eq!(res["results"][0]["id"], "rare-1", "got {res}");

    // Rare proper noun mid-word transposition: "verahegen" -> recovers "rare-1".
    let res2 = client
        .call_blocking("search", json!({"q": "fernand verahegen", "size": 5}))
        .unwrap();
    assert_eq!(res2["results"][0]["id"], "rare-1", "got {res2}");
}

#[test]
fn html_crawler_cli_extraction_anchors_exclusions_and_cache() {
    let tmp = tempfile::tempdir().unwrap();
    let site = tmp.path().join("site");
    fs::create_dir_all(site.join("docs")).unwrap();
    fs::create_dir_all(site.join("private")).unwrap();

    fs::write(
        site.join("index.html"),
        r#"<!doctype html>
<html lang="fr">
<head>
  <title>Ignored Title</title>
  <meta property="og:title" content="Accueil &mdash; Caf&eacute; &amp; Co">
  <meta name="description" content="Guide de recherche statique &#x2603;">
  <style>.hidden{color:red}</style>
  <script>var secret = "neverindexthis";</script>
</head>
<body>
  <nav data-rangefind-ignore>navskip</nav>
  <main data-rangefind-body>
    <h1 id="intro"><em>Range</em>find 2.0</h1>
    <p>Texte principal avec un <span aria-hidden="true">ariaskip</span> et <span hidden>hiddenskip</span>
       et <span inert>inertskip</span> et <span style="display: none;">styleskip</span>.</p>
    <svg><text>svgskip</text></svg>
    <math><mi>mathskip</mi></math>
    <iframe src="x">iframeskip</iframe>
    <canvas>canvasskip</canvas>
    <section id="perf">
      <h2>Performance</h2>
      <p>Recherche ultra-rapide sans serveur.</p>
      <pre>fn main() { println!("codeonlytoken"); }</pre>
    </section>
  </main>
  <footer>footerskip</footer>
</body>
</html>"#,
    )
    .unwrap();
    fs::write(
        site.join("docs/guide.html"),
        r#"<html lang="en"><head><title>API Guide</title></head><body><h1>API</h1><p>Endpoints overview.</p></body></html>"#,
    )
    .unwrap();
    fs::write(
        site.join("private/secret.html"),
        r#"<html><body><p>excludedtoken</p></body></html>"#,
    )
    .unwrap();

    let out = tmp.path().join("out");
    let cache = tmp.path().join("html-cache.json");
    let status = Command::new(env!("CARGO_BIN_EXE_rangefind-build"))
        .args([
            "html",
            "--input",
            site.to_str().unwrap(),
            "--output",
            out.to_str().unwrap(),
            "--base-url",
            "/app",
            "--exclude",
            "private/**",
            "--cache",
            cache.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(cache.exists());

    let client = open_engine(&out);
    let r = client.call_blocking("search", json!({"q": "rangefind"})).unwrap();
    assert_eq!(r["total"], 1);
    let doc = &r["results"][0];
    assert_eq!(doc["url"], "/app/");
    assert_eq!(doc["title"], "Accueil — Café & Co");
    assert_eq!(doc["lang"], "fr");
    assert!(doc["description"].as_str().unwrap().contains('☃'));
    assert!(doc["body"].as_str().unwrap().contains("Rangefind 2.0"));
    assert_eq!(doc["sections"][0]["id"], "intro");
    assert_eq!(doc["sections"][1]["id"], "perf");
    assert!(doc["code"].as_str().unwrap().contains("codeonlytoken"));

    for forbidden in [
        "neverindexthis",
        "navskip",
        "ariaskip",
        "hiddenskip",
        "inertskip",
        "styleskip",
        "svgskip",
        "mathskip",
        "iframeskip",
        "canvasskip",
        "footerskip",
        "excludedtoken",
    ] {
        let hit = client.call_blocking("search", json!({"q": forbidden, "typo": false})).unwrap();
        assert_eq!(hit["total"], 0, "expected {forbidden} to be stripped");
    }

    // Second run reuses incremental cache into a fresh output dir.
    let out2 = tmp.path().join("out2");
    let status2 = Command::new(env!("CARGO_BIN_EXE_rangefind-build"))
        .args([
            "html",
            "--input",
            site.to_str().unwrap(),
            "--output",
            out2.to_str().unwrap(),
            "--cache",
            cache.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(status2.status.success());
    assert_eq!(open_engine(&out2).call_blocking("search", json!({"q": "endpoints"})).unwrap()["total"], 1);
}

#[test]
fn polygons_streaming_gzip_geojson() {
    let tmp = tempfile::tempdir().unwrap();
    let gz_path = tmp.path().join("zones.geojson.gz");
    let fc = json!({
        "type": "FeatureCollection",
        "features": [{
            "type": "Feature",
            "id": "z1",
            "properties": { "kind": "zec", "name": "Gzipped Zec" },
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-71.0, 47.0], [-70.5, 47.0], [-70.5, 47.5], [-71.0, 47.5], [-71.0, 47.0]]]
            }
        }]
    });
    let mut enc = flate2::write::GzEncoder::new(
        fs::File::create(&gz_path).unwrap(),
        flate2::Compression::fast(),
    );
    enc.write_all(&serde_json::to_vec(&fc).unwrap()).unwrap();
    enc.finish().unwrap();

    let out = tmp.path().join("poly");
    let manifest = build_polygons(
        &[PolygonInput {
            layer: "zones".into(),
            path: gz_path,
        }],
        &out,
        &PolygonBuildOptions::default(),
    )
    .unwrap();
    assert_eq!(manifest["geoPolygons"]["feature_count"], 1);
    let client = open_engine(&out);
    let hit = client
        .call_blocking("geoContains", json!({"lat": 47.2, "lon": -70.7}))
        .unwrap();
    assert_eq!(hit["matches"][0]["id"], "z1");
}

#[test]
fn cjk_dakuten_compounds_and_single_char_queries() {
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("cjk.jsonl");
    let docs = [
        json!({"id": "ja_hashi", "title": "はし", "body": "はし 橋のたもと"}),
        json!({"id": "ja_bashi", "title": "ばし", "body": "ばし 鉄橋ばし"}),
        json!({"id": "ja_pashi", "title": "ぱし", "body": "ぱし ぱしっと決める"}),
        json!({"id": "ja_nihonbashi", "title": "日本橋", "body": "東京都中央区日本橋の図書館で検索する"}),
        json!({"id": "zh_search", "title": "静态搜索引擎", "body": "静态搜索引擎支持快速全文检索"}),
        json!({"id": "ko_ganada", "title": "가나다", "body": "가나다 한국어 문서"}),
        json!({"id": "ko_gakdo", "title": "각도", "body": "각도 측정 알고리즘"}),
    ];
    let mut f = fs::File::create(&input).unwrap();
    for doc in &docs {
        writeln!(f, "{doc}").unwrap();
    }
    drop(f);

    let out = tmp.path().join("cjk-idx");
    let cfg: Config = serde_json::from_value(json!({
        "analysis": { "languages": ["ja", "zh", "ko", "en"] }
    }))
    .unwrap();
    build(&input, &out, &cfg).unwrap();

    let client = open_engine(&out);
    let ids_for = |q: &str| -> Vec<String> {
        let res = client
            .call_blocking("search", json!({"q": q, "size": 10}))
            .unwrap();
        res["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_owned())
            .collect()
    };

    let hashi = ids_for("はし");
    assert_eq!(hashi.first().map(String::as_str), Some("ja_hashi"));
    assert!(!hashi.iter().any(|id| id == "ja_bashi" || id == "ja_pashi"));

    let bashi = ids_for("ばし");
    assert_eq!(bashi.first().map(String::as_str), Some("ja_bashi"));
    assert!(!bashi.iter().any(|id| id == "ja_hashi" || id == "ja_pashi"));

    let pashi = ids_for("ぱし");
    assert_eq!(pashi.first().map(String::as_str), Some("ja_pashi"));
    assert!(!pashi.iter().any(|id| id == "ja_hashi" || id == "ja_bashi"));

    let zh = ids_for("静态搜索引擎");
    assert_eq!(zh.first().map(String::as_str), Some("zh_search"));

    let ko = ids_for("각도");
    assert_eq!(ko.first().map(String::as_str), Some("ko_gakdo"));
    assert!(!ko.iter().any(|id| id == "ko_ganada"));

    // 1-char query must match inside a >10-char compound sentence ("日本橋").
    let single = ids_for("橋");
    assert!(
        single.iter().any(|id| id == "ja_nihonbashi"),
        "expected ja_nihonbashi in {single:?}"
    );
    assert!(
        single.iter().any(|id| id == "ja_hashi"),
        "expected ja_hashi in {single:?}"
    );
}
