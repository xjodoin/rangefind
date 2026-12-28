#![cfg(feature = "engine")]
//! Robustness regressions: cancelled loads, concurrent load failures, the
//! file transport's descriptor bound and range clamping, the gzip inflate
//! cap, the C ABI's range-length validation and `JoinAll`'s per-child wakes.

use std::cell::Cell;
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use rangefind::engine::io::{inflate_limited, inflate_object};
use rangefind::engine::{Engine, EngineOptions};
use rangefind::pointer::Pointer;
use rangefind::rt::{join_all, Promise, Runtime};
use rangefind::transport::{ByteRange, FetchRequest, FetchResponse, FileTransport, HostTransport, Transport};
use rangefind::util::bytes::Bytes;
use serde_json::{json, Value};

fn index_base(name: &str) -> Option<String> {
    let dir: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/parity").join(name).join("index");
    if !dir.exists() {
        eprintln!("skipping: run `npm run fixtures` first");
        return None;
    }
    Some(format!("{}/", dir.display()))
}

/// Answer every queued host request from disk; `fail` picks requests to
/// answer with an error instead.
fn serve(transport: &HostTransport, fail: &mut dyn FnMut(&FetchRequest) -> bool) {
    for (id, request) in transport.take_requests() {
        if fail(&request) {
            transport.complete(id, Err(rangefind::error::Error::new("injected failure")));
            continue;
        }
        let response = match std::fs::read(&request.url) {
            Err(_) => Ok(FetchResponse::Missing),
            Ok(data) if request.ranges.is_empty() => Ok(FetchResponse::Ok(vec![Bytes::new(data)])),
            Ok(data) => Ok(FetchResponse::Ok(
                request
                    .ranges
                    .iter()
                    .map(|range| {
                        let start = (range.offset as usize).min(data.len());
                        let end = (start + range.length as usize).min(data.len());
                        Bytes::new(data[start..end].to_vec())
                    })
                    .collect(),
            )),
        };
        transport.complete(id, response);
    }
}

fn open_host_engine(base: &str) -> (Rc<HostTransport>, Runtime, Engine) {
    let transport = Rc::new(HostTransport::new());
    let runtime = Runtime::new();
    let dyn_transport: Rc<dyn Transport> = transport.clone();
    let inner = runtime.clone();
    let base = base.to_string();
    let opened = runtime.start(async move { Engine::open_with_runtime(dyn_transport, &base, EngineOptions::default(), inner).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve(&transport, &mut |_| false);
        if opened.is_settled() {
            break;
        }
    }
    let engine = opened.peek().expect("open settled").expect("open ok");
    (transport, runtime, engine)
}

fn drive<T: Clone>(runtime: &Runtime, transport: &HostTransport, promise: &Promise<T>, fail: &mut dyn FnMut(&FetchRequest) -> bool) {
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve(transport, fail);
        if promise.is_settled() {
            return;
        }
    }
    panic!("operation never settled (in flight: {})", transport.in_flight());
}

fn reference(base: &str, params: Value) -> Value {
    let engine = Engine::open_blocking(Rc::new(FileTransport::new()), base, EngineOptions::default()).unwrap();
    engine.call_blocking("search", params).unwrap()
}

/// Finding 1: a search future dropped while its fetch is unanswered used to
/// leave "Rangefind request was cancelled." cached (directory root/pages)
/// or reserved promises pending forever (posting packs, blocks), so the
/// next query failed or hung. Every cancellation point must leave the
/// engine as good as new.
#[test]
fn dropped_search_does_not_poison_caches() {
    let Some(base) = index_base("blocks") else { return };
    let params = json!({ "q": "museum", "size": 10 });
    let expected = reference(&base, params.clone());
    for cancel_after in 1..=8 {
        let (transport, runtime, engine) = open_host_engine(&base);
        {
            let first = engine.clone();
            let first_params = params.clone();
            let mut future = Box::pin(async move { first.search(first_params).await });
            let mut cx = Context::from_waker(Waker::noop());
            for step in 0..cancel_after {
                if future.as_mut().poll(&mut cx).is_ready() {
                    break;
                }
                if step + 1 < cancel_after {
                    serve(&transport, &mut |_| false);
                }
            }
            // Dropped here with its last requests unanswered.
        }
        let _ = transport.take_requests();
        let second = engine.clone();
        let second_params = params.clone();
        let promise = runtime.start(async move { second.search(second_params).await });
        drive(&runtime, &transport, &promise, &mut |_| false);
        let got = promise.peek().unwrap().unwrap_or_else(|error| panic!("cancel after {cancel_after}: {}", error.message()));
        assert_eq!(got["results"], expected["results"], "cancel after {cancel_after}");
    }
}

/// Finding 6: a query that finds a key already in flight for another query
/// must surface that load's failure, not read the shard as missing.
#[test]
fn concurrent_load_failure_propagates() {
    let Some(base) = index_base("blocks") else { return };
    let (transport, runtime, engine) = open_host_engine(&base);
    let (a_engine, b_engine) = (engine.clone(), engine.clone());
    let a = runtime.start(async move { a_engine.search(json!({ "q": "museum", "size": 10 })).await });
    let b = runtime.start(async move { b_engine.search(json!({ "q": "museum library", "size": 10 })).await });
    // Fail only the first posting-pack request (query A's shard); B's own
    // shard loads succeed, but B also needs A's shard.
    let mut failed = false;
    let mut fail = |request: &FetchRequest| {
        // Windows paths resolve with `\` separators.
        if !failed && request.url.replace('\\', "/").contains("terms/packs/") {
            failed = true;
            return true;
        }
        false
    };
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve(&transport, &mut fail);
        if a.is_settled() && b.is_settled() {
            break;
        }
    }
    assert!(failed, "the fixture issued no posting-pack request");
    assert!(matches!(a.peek(), Some(Err(_))), "A must fail: {:?}", a.peek().map(|r| r.map(|v| v["total"].clone())));
    assert!(matches!(b.peek(), Some(Err(_))), "B must see A's failure, got {:?}", b.peek().map(|r| r.map(|v| v["total"].clone())));
    // And nothing stays poisoned: the same queries succeed afterwards.
    let retry_engine = engine.clone();
    let retry = runtime.start(async move { retry_engine.search(json!({ "q": "museum library", "size": 10 })).await });
    drive(&runtime, &transport, &retry, &mut |_| false);
    assert!(matches!(retry.peek(), Some(Ok(_))));
}

/// Finding 1 (prefetch): an engine opened with `Engine::open` owns a runtime
/// nothing drives, so it must not count as driven (sharded prefetch is then
/// skipped instead of parking tasks that hold the engine forever).
#[test]
fn undriven_runtime_reports_it() {
    let runtime = Runtime::new();
    assert!(!runtime.is_driven());
    runtime.run_until_stalled();
    assert!(runtime.is_driven());
}

/// A stalled blocking call drops its future instead of leaving it parked.
#[test]
fn stalled_block_on_releases_its_future() {
    let runtime = Runtime::new();
    let held = Rc::new(());
    let never: Promise<u32> = Promise::pending();
    let witness = held.clone();
    let result = runtime.block_on(async move {
        let _keep = witness;
        never.await
    });
    assert!(result.is_err());
    assert_eq!(Rc::strong_count(&held), 1, "the stalled future was not dropped");
    assert_eq!(runtime.pending_tasks(), 0);
}

fn scratch_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rangefind-robustness-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn fetch_now(transport: &FileTransport, url: &str, ranges: Vec<ByteRange>) -> rangefind::error::Result<FetchResponse> {
    transport.fetch(FetchRequest { url: url.to_string(), ranges }).peek().expect("file transport settles synchronously")
}

/// Finding 3: handles used to be cached forever, so ~253 distinct files hit
/// EMFILE under `ulimit -n 256`. They now live in a bounded LRU.
#[test]
fn file_transport_bounds_open_handles() {
    let dir = scratch_dir("fds");
    let transport = FileTransport::with_max_open_files(4);
    for index in 0..300 {
        let path = dir.join(format!("f{index}"));
        std::fs::write(&path, format!("file {index}")).unwrap();
        match fetch_now(&transport, &path.display().to_string(), vec![ByteRange { offset: 0, length: 4 }]).unwrap() {
            FetchResponse::Ok(parts) => assert_eq!(&*parts[0], b"file"),
            FetchResponse::Missing => panic!("missing"),
        }
        assert!(transport.open_files() <= 4);
    }
    // Missing files are not remembered: one that appears later is found.
    let late = dir.join("late");
    let late_url = late.display().to_string();
    assert!(matches!(fetch_now(&transport, &late_url, vec![]), Ok(FetchResponse::Missing)));
    std::fs::write(&late, b"now").unwrap();
    assert!(matches!(fetch_now(&transport, &late_url, vec![]), Ok(FetchResponse::Ok(_))));
    std::fs::remove_dir_all(&dir).ok();
}

/// Finding 4: a corrupt pointer length (2^52) used to allocate the whole
/// length up front and abort. The read is clamped to what the file holds;
/// an offset past the end fails like an HTTP 416.
#[test]
fn file_transport_clamps_ranges() {
    let dir = scratch_dir("ranges");
    let path = dir.join("data.bin");
    std::fs::File::create(&path).unwrap().write_all(b"0123456789").unwrap();
    let url = path.display().to_string();
    let transport = FileTransport::new();
    match fetch_now(&transport, &url, vec![ByteRange { offset: 4, length: 1 << 52 }, ByteRange { offset: 10, length: 5 }]).unwrap() {
        FetchResponse::Ok(parts) => {
            assert_eq!(&*parts[0], b"456789");
            assert!(parts[1].is_empty());
        }
        FetchResponse::Missing => panic!("missing"),
    }
    let error = fetch_now(&transport, &url, vec![ByteRange { offset: 11, length: 1 }]).unwrap_err();
    assert!(error.message().contains("Range request failed"), "{}", error.message());
    let error = fetch_now(&transport, &url, vec![ByteRange { offset: u64::MAX, length: u64::MAX }]).unwrap_err();
    assert!(error.message().contains("Range request failed"));
    // Plain paths are used verbatim: `?`, `#` and `%` are file-name bytes
    // (Windows forbids `?` in file names).
    let odd = dir.join(if cfg!(windows) { "a#c%20d.bin" } else { "a?b#c%20d.bin" });
    std::fs::write(&odd, b"odd").unwrap();
    assert!(matches!(fetch_now(&transport, &odd.display().to_string(), vec![]), Ok(FetchResponse::Ok(_))));
    std::fs::remove_dir_all(&dir).ok();
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

/// Finding 5: a gzip bomb must fail with an error, not OOM-abort.
#[test]
fn inflate_is_capped() {
    let bomb = gzip(&vec![0u8; 8 << 20]);
    assert!(bomb.len() < 64 << 10);
    let error = inflate_limited(&bomb, 1 << 20).unwrap_err();
    assert!(error.message().contains("maxInflateBytes"), "{}", error.message());
    assert_eq!(inflate_limited(&bomb, 8 << 20).unwrap().len(), 8 << 20);
    // A pointer's logicalLength bounds its object to a small multiple.
    let mut pointer = Pointer::new("p", 0, bomb.len() as u64);
    pointer.logical_length = Some(1024);
    assert!(inflate_object(&Bytes::new(bomb.clone()), &pointer, "bomb", false).is_err());
    pointer.logical_length = Some(8 << 20);
    assert_eq!(inflate_object(&Bytes::new(bomb), &pointer, "bomb", false).unwrap().len(), 8 << 20);
}

/// Finding 5 (option): `maxInflateBytes` caps whole-object inflates.
#[test]
fn max_inflate_bytes_option_applies() {
    let Some(base) = index_base("blocks") else { return };
    let tiny = EngineOptions::from_json(json!({ "maxInflateBytes": 16 }));
    let engine = Engine::open_blocking(Rc::new(FileTransport::new()), &base, tiny).unwrap();
    let error = engine.call_blocking("search", json!({ "q": "museum", "size": 10 })).unwrap_err();
    assert!(error.message().contains("maxInflateBytes"), "{}", error.message());
}

/// Finding 7: a wide join whose children complete one at a time must poll
/// only the woken child each time — O(n) polls in total, not O(n²).
#[test]
fn join_all_polls_only_woken_children() {
    const N: usize = 500;
    let runtime = Runtime::new();
    let polls = Rc::new(Cell::new(0usize));
    let gates: Vec<Promise<usize>> = (0..N).map(|_| Promise::pending()).collect();
    let children: Vec<_> = gates
        .iter()
        .cloned()
        .map(|gate| {
            let polls = polls.clone();
            let mut gate = Box::pin(gate);
            std::future::poll_fn(move |cx| {
                polls.set(polls.get() + 1);
                match gate.as_mut().poll(cx) {
                    Poll::Ready(value) => Poll::Ready(value.unwrap()),
                    Poll::Pending => Poll::Pending,
                }
            })
        })
        .collect();
    let out = runtime.start(async move { Ok(join_all(children).await) });
    runtime.run_until_stalled();
    for (index, gate) in gates.iter().enumerate() {
        gate.resolve(index);
        runtime.run_until_stalled();
    }
    assert_eq!(out.peek().unwrap().unwrap(), (0..N).collect::<Vec<_>>());
    assert_eq!(polls.get(), 2 * N, "each child is polled once up front and once when woken");
}

// ===========================================================================
// Rangefind 2.0 core engine verification suite
// ===========================================================================

#[test]
fn rf2_folding_preserves_hangul_dakuten_and_folds_latin() {
    use rangefind::util::fold::fold_multi;

    // Hangul syllables MUST stay composed (not decomposed into Jamo).
    let hangul = "한국어 검색";
    let folded_hangul = fold_multi(hangul, true);
    assert_eq!(folded_hangul, hangul);
    assert!(!folded_hangul.chars().any(|c| ('\u{1100}'..='\u{11FF}').contains(&c)));

    // Japanese dakuten / handakuten preserved (precomposed and combining).
    let ga = fold_multi("が", true);
    assert_eq!(ga, "が");
    let decomposed_ga = fold_multi("か\u{3099}", true);
    assert!(decomposed_ga.contains('\u{3099}') || decomposed_ga == "が", "got {decomposed_ga:?}");
    let half_ga = fold_multi("ｶﾞ", true);
    assert!(half_ga.contains('\u{3099}') || half_ga == "ガ", "got {half_ga:?}");

    // Latin diacritics, sharp s, ligatures, Greek final sigma.
    assert_eq!(fold_multi("Straße œuvre æther Øresund Łódź İstanbul", true), "strasse oeuvre aether oresund lodz istanbul");
    assert_eq!(fold_multi("Café", true), "cafe");
    assert_eq!(fold_multi("Café", false), "café");
    assert_eq!(fold_multi("λόγος", true), "λογοσ");
}

#[test]
fn rf2_stemmers_porter2_french_and_german() {
    use rangefind::analysis::stemmer_for;
    let en = stemmer_for("en").expect("en stemmer");
    assert_eq!(en("foxes"), "fox");
    assert_eq!(en("boxes"), "box");
    assert_eq!(en("churches"), "church");
    assert_eq!(en("making"), "make");
    assert_eq!(en("studies"), en("studied"));

    let fr = stemmer_for("fr").expect("fr stemmer");
    assert_eq!(fr("paris"), "paris");
    assert_eq!(fr("rue"), "rue");
    assert_eq!(fr("rues"), fr("rue"));
    assert_eq!(fr("chevaux"), "cheval");

    let de = stemmer_for("de").expect("de stemmer");
    assert_eq!(de("muenchen"), de(&rangefind::util::fold::fold_multi("münchen", true)));
    assert_eq!(de("koeln"), de(&rangefind::util::fold::fold_multi("köln", true)));
}

#[test]
fn rf2_exact_punctuation_tie_break() {
    use rangefind::engine::search::{apply_exact_punctuation_tie_break, has_query_punctuation};
    assert!(has_query_punctuation("Alain-Fournier"));
    assert!(!has_query_punctuation("Alain Fournier"));

    let mut results = vec![
        json!({ "index": 1, "title": "Alain Fournier", "score": 10.5 }),
        json!({ "index": 2, "title": "Alain-Fournier", "score": 10.0 }),
    ];
    apply_exact_punctuation_tie_break("Alain-Fournier", &mut results);
    assert_eq!(results[0]["index"], json!(2));

    let mut alpes = vec![
        json!({ "index": 10, "name": "Alpes Maritimes", "score": 8.0 }),
        json!({ "index": 11, "name": "Alpes-Maritimes", "score": 8.0 }),
    ];
    apply_exact_punctuation_tie_break("Alpes-Maritimes", &mut alpes);
    assert_eq!(alpes[0]["index"], json!(11));
}

#[test]
fn rf2_unknown_facet_filter_and_dense_facet_column() {
    use rangefind::codec::doc_values::{DocValue, DocValueColumn, FacetValue};
    use rangefind::codec::postings::BlockFilters;
    use rangefind::engine::filters::{block_may_pass, BlockFilterPlan};
    use std::collections::HashSet;

    // Empty selected set must match nothing (not everything).
    let empty: HashSet<u32> = HashSet::new();
    assert!(!DocValue::Missing.facet_matches(&empty));
    assert!(!DocValue::Facet(FacetValue::Codes(vec![1])).facet_matches(&empty));
    assert!(!DocValue::Facet(FacetValue::Words(vec![0b11])).facet_matches(&empty));

    // Impossible BlockFilterPlan blocks every block immediately.
    let plan = BlockFilterPlan { active: true, impossible: true, ..Default::default() };
    assert!(!block_may_pass(&BlockFilters::empty(), Some(&plan)));

    // DenseFacet column iterates exact set bit codes (including > 32).
    let col = DocValueColumn::DenseFacet { words: vec![0b1010, 0b1], stride: 2 };
    let mut codes = Vec::new();
    col.for_each_facet_code(0, |c| codes.push(c));
    assert_eq!(codes, vec![1, 3, 32]);
}

#[test]
fn rf2_posting_segment_v7_roundtrip_and_bmw_exactness_oracle() {
    use rangefind::codec::postings::{
        encode_posting_segment_v7, parse_posting_segment, PostingManifest, PostingTermV7Input, POSTING_SEGMENT_V7_FORMAT,
    };
    use rangefind::codec::verify_pointer;
    use rangefind::codec::xxh3_64;
    use rangefind::engine::text::execute_bmw;
    use roaring::RoaringBitmap;
    use std::collections::HashMap;

    // Build deterministic synthetic corpus with 600 docs across multiple 128-doc BP128 blocks.
    let mut terms_input = Vec::new();
    let specs: &[(&str, u32, u16)] = &[
        ("alpha", 1, 7),
        ("beta", 3, 19),
        ("gamma", 5, 29),
        ("alpha~", 2, 11),
        ("zeta", 4, 13),
    ];
    for (i, &(name, stride, mult)) in specs.iter().enumerate() {
        let mut docs = Vec::new();
        let mut imps = Vec::new();
        let mut d = (i as u32) % 3;
        while d < 2500 {
            docs.push(d);
            imps.push(((d.wrapping_mul(mult as u32) ^ (i as u32 * 97)) % 500 + 1) as u16);
            d += stride;
        }
        terms_input.push(PostingTermV7Input { term: name.to_string(), df: docs.len() as u32, docs, impacts: imps, block_filters: Vec::new() });
    }
    let raw_terms = terms_input.clone();
    let seg_bytes = encode_posting_segment_v7(terms_input, &[]).expect("encode v7");

    // Verify raw 8-byte xxh3_64 checksum via Pointer::with_xxh3.
    let hash = xxh3_64(&seg_bytes);
    let ptr = Pointer::new("seg.bin", 0, seg_bytes.len() as u64).with_xxh3(hash);
    verify_pointer(&seg_bytes, &ptr, "seg.bin").expect("xxh3 verify");

    let manifest = PostingManifest::default();
    let seg = parse_posting_segment(Bytes::new(seg_bytes), &manifest).expect("parse v7");
    assert_eq!(seg.format(), POSTING_SEGMENT_V7_FORMAT);
    assert!(seg.is_v7());
    assert!(seg.term("nonexistent_term_xyz").is_none());

    // Add 35+ terms in a second segment to exercise front-coded restart binary search.
    let many: Vec<PostingTermV7Input> = (0..45)
        .map(|i| PostingTermV7Input {
            term: format!("word_{i:03}"),
            df: 2,
            docs: vec![i, i + 200],
            impacts: vec![(i + 10) as u16, (i + 5) as u16],
            block_filters: Vec::new(),
        })
        .collect();
    let many_bytes = encode_posting_segment_v7(many, &[]).unwrap();
    let many_seg = parse_posting_segment(Bytes::new(many_bytes), &manifest).unwrap();
    for i in [0u32, 1, 15, 16, 17, 31, 32, 44] {
        let e = many_seg.term(&format!("word_{i:03}")).expect("restart lookup hit");
        assert!(e.is_v7);
        assert_eq!(e.df, 2);
    }
    assert!(many_seg.term("word_999").is_none());

    // Compare execute_bmw against brute-force oracle (with ~ bonus term, coord_bonus, and Roaring filter).
    let alpha = seg.term("alpha").unwrap();
    let beta = seg.term("beta").unwrap();
    let gamma = seg.term("gamma").unwrap();
    let alpha_bonus = seg.term("alpha~").unwrap();
    let items = vec![
        (&seg, &*alpha, true, false),
        (&seg, &*beta, true, false),
        (&seg, &*gamma, true, false),
        (&seg, &*alpha_bonus, false, true),
    ];
    let coord_bonus = 500i64;
    let mut filter = RoaringBitmap::new();
    for d in (0..2500u32).step_by(2) {
        filter.insert(d);
    }
    let mut full_oracle_scores: HashMap<i32, (i64, u32)> = HashMap::new();
    for t in &raw_terms {
        let is_base = matches!(t.term.as_str(), "alpha" | "beta" | "gamma");
        let is_known = is_base || t.term == "alpha~";
        if !is_known {
            continue;
        }
        for (&d, &imp) in t.docs.iter().zip(&t.impacts) {
            if !filter.contains(d) {
                continue;
            }
            let e = full_oracle_scores.entry(d as i32).or_insert((0, 0));
            e.0 += imp as i64;
            if is_base {
                e.1 += 1;
                e.0 += coord_bonus;
            }
        }
    }
    let mut full_oracle: Vec<(i32, i64)> = full_oracle_scores
        .into_iter()
        .filter(|(_, (_, h))| *h > 0)
        .map(|(d, (s, _))| (d, s))
        .collect();
    full_oracle.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));

    for top_k in [1usize, 5, 15, 50] {
        let (bmw_top, skipped, decoded) = execute_bmw(&items, top_k, coord_bonus, None, |doc| filter.contains(doc as u32));
        let expected = &full_oracle[..top_k.min(full_oracle.len())];
        assert_eq!(bmw_top.len(), expected.len(), "top_k={top_k} skipped={skipped} decoded={decoded}");
        assert_eq!(bmw_top.as_slice(), expected, "BMW must match brute-force oracle exactly for top_k={top_k}");
    }
}

#[test]
fn rf2_doc_page_v4_selective_and_zstd_roundtrip() {
    use rangefind::codec::doc_pages::{
        decode_doc_page_v4, decode_doc_page_v4_rows, encode_doc_page_v4,
    };
    let fields = vec!["title".to_string(), "year".to_string(), "active".to_string()];
    let field_vals: Vec<Value> = fields.iter().map(|s| json!(s)).collect();
    let docs: Vec<Value> = (0..32)
        .map(|i| json!({ "title": format!("Document #{i}"), "year": 2000 + i, "active": i % 2 == 0 }))
        .collect();
    let raw = encode_doc_page_v4(&docs, &fields).expect("encode v4");
    let decoded = decode_doc_page_v4(&raw, &field_vals, 100).expect("decode v4");
    assert_eq!(decoded.len(), 32);
    assert_eq!(decoded[5]["title"], json!("Document #5"));
    assert_eq!(decoded[5]["year"], json!(2005));
    assert_eq!(decoded[5]["active"], json!(false));

    let picked = decode_doc_page_v4_rows(&raw, &field_vals, 100, &[0, 7, 31]).expect("selective decode");
    assert_eq!(picked.len(), 3);
    assert_eq!(picked[0].0, 0);
    assert_eq!(picked[1].1["title"], json!("Document #7"));
    assert_eq!(picked[2].1["year"], json!(2031));

    #[cfg(feature = "zstd-pages")]
    {
        use rangefind::codec::doc_pages::{decode_doc_page_v4_zstd, encode_doc_page_v4_zstd};
        let comp = encode_doc_page_v4_zstd(&docs, &fields, 3, None).expect("encode v4 zstd");
        assert!(rangefind::engine::io::is_zstd(&comp));
        // Transparent inflate_limited supports zstd natively.
        let inflated = inflate_limited(&comp, 1 << 20).expect("inflate zstd");
        assert_eq!(&*inflated, &raw[..]);
        let round = decode_doc_page_v4_zstd(&comp, raw.len(), &field_vals, 100, None).expect("decode v4 zstd");
        assert_eq!(round[12]["title"], json!("Document #12"));
    }
}

#[test]
fn rf2_filter_bitmap_v3_roaring_and_dvm_v2_roundtrip() {
    use rangefind::codec::doc_value_manifest::{
        encode_doc_value_manifest_v2, parse_doc_value_manifest, DocValueChunkMeta, DocValueFieldMeta, DocValuesMeta,
        DOC_VALUE_MANIFEST_V2_FORMAT,
    };
    use rangefind::codec::filter_bitmap::{encode_filter_bitmap_v3, parse_filter_bitmap, FilterBitmapData};

    let raw = encode_filter_bitmap_v3(10_000, [1u32, 42, 777, 9999]).expect("encode rfbm v3");
    let bm = parse_filter_bitmap(Bytes::new(raw)).expect("parse rfbm v3");
    assert!(matches!(bm.data, FilterBitmapData::Roaring(_)));
    assert!(bm.has(1) && bm.has(42) && bm.has(777) && bm.has(9999));
    assert!(!bm.has(0) && !bm.has(43) && !bm.has(10_000));

    let ptr = Pointer::new("dv0.bin", 128, 64).with_xxh3(0x0123_4567_89ab_cdef);
    let mut meta = DocValuesMeta::new(
        "packs".into(),
        "zstd".into(),
        DOC_VALUE_MANIFEST_V2_FORMAT.into(),
        4096,
        None,
        Some(100),
        vec![DocValueFieldMeta {
            name: "year".into(),
            kind: "number".into(),
            type_: "int".into(),
            words: 0,
            chunks: vec![Some(DocValueChunkMeta {
                start: 0,
                count: 100,
                pointer: Pointer { logical_length: Some(256), ..ptr },
                pack_index: Some(0),
                width: 4,
                min: Some(1990.0),
                max: Some(2026.0),
                words: None,
            })],
            lookup_chunks: Vec::new(),
        }],
        vec!["dv0.bin".into()],
        None,
    );
    let encoded = encode_doc_value_manifest_v2(&meta);
    let parsed = parse_doc_value_manifest(&encoded).expect("parse rfdvm-v2");
    assert_eq!(parsed.format, DOC_VALUE_MANIFEST_V2_FORMAT);
    let chunk = parsed.field("year").unwrap().chunks[0].as_ref().unwrap();
    assert_eq!(chunk.pointer.xxh3_64(), Some(0x0123_4567_89ab_cdef));
    assert_eq!(chunk.pointer.logical_length, Some(256));
    assert_eq!(chunk.min, Some(1990.0));
    meta.total = Some(100);
}

#[test]
fn rf2_vector_simd_sq4_fwht_and_v2_roundtrip() {
    use rangefind::vector::*;

    // SIMD dot_int8_slice matches scalar oracle across odd and wide lengths.
    for len in [1usize, 7, 15, 16, 31, 32, 63, 128, 384, 513] {
        let a: Vec<i8> = (0..len).map(|i| ((i * 37) % 251) as i8).collect();
        let b: Vec<i8> = (0..len).map(|i| ((i * 53) % 241) as i8).collect();
        let expected: i32 = a.iter().zip(&b).map(|(&x, &y)| x as i32 * y as i32).sum();
        assert_eq!(dot_int8_slice(&a, &b), expected, "len={len}");
    }

    // SQ4 pack + dot reconstruction stays accurate.
    let v: Vec<f32> = (0..128).map(|i| ((i as f32) - 64.0) / 64.0).collect();
    let (packed, scale, min) = pack_sq4(&v);
    let approx = dot_f32_sq4_slice(&v, &packed, scale, min);
    let exact: f32 = v.iter().map(|x| x * x).sum();
    assert!((approx - exact).abs() / exact < 0.05, "approx={approx} exact={exact}");

    // FWHT preserves L2 norm (orthogonal rotation).
    let mut r = v.clone();
    let norm_before: f32 = r.iter().map(|x| x * x).sum::<f32>().sqrt();
    sign_flip_fwht(&mut r, 0x4242);
    let norm_after: f32 = r.iter().map(|x| x * x).sum::<f32>().sqrt();
    assert!((norm_before - norm_after).abs() < 1e-3);

    // rfveccluster-v2 with coalesced inline refine round-trip.
    let docs = vec![10u32, 20u32];
    let ords = vec![0u32, 1u32];
    let scales = vec![0.1f32, 0.2f32];
    let codes = vec![1u8, 2, 3, 4, 5, 6, 7, 8];
    let inline_refine = vec![0u8; 2 * (4 + 4)];
    let page_bytes = encode_vector_cluster_page_v2(
        "emb", 0, VectorEncoding::Int8, 4, 4, &docs, &ords, &scales, &[], &codes, Some(&inline_refine),
    ).expect("encode cluster v2");
    let page = decode_vector_cluster_page_bytes(Bytes::new(page_bytes), Some("emb")).expect("decode cluster v2");
    assert_eq!(page.docs, docs);
    assert_eq!(page.codes(), &[1i8, 2, 3, 4, 5, 6, 7, 8]);
    assert!(page.inline_refine_row(0).is_some());
    assert!(page.inline_refine_row(1).is_some());
}

#[test]
fn rf2_symspell_typo_index_v2_roundtrip_and_recall() {
    use rangefind::typo::{encode_typo_index_v2, parse_typo_index_v2};

    let vocab = vec![
        ("bille".to_string(), 120u32),
        ("bernard".to_string(), 450u32),
        ("bastet".to_string(), 300u32),
        ("bat".to_string(), 10u32),
        ("restaurant".to_string(), 900u32),
    ];
    let bytes = encode_typo_index_v2(&vocab, 2);
    let idx = parse_typo_index_v2(Bytes::new(bytes)).expect("parse rftypo-v2");

    let h_bille = idx.lookup("iblle", 1, 5);
    assert_eq!(h_bille.first().map(|h| h.term.as_str()), Some("bille"), "hits={h_bille:?}");

    let h_bernard = idx.lookup("brnard", 1, 5);
    assert_eq!(h_bernard.first().map(|h| h.term.as_str()), Some("bernard"), "hits={h_bernard:?}");

    let h_bastet = idx.lookup("batet", 2, 5);
    assert_eq!(h_bastet.first().map(|h| h.term.as_str()), Some("bastet"), "hits={h_bastet:?}");

    let h_rest = idx.lookup("restuarnt", 2, 5);
    assert_eq!(h_rest.first().map(|h| h.term.as_str()), Some("restaurant"), "hits={h_rest:?}");
}

#[test]
fn rf2_utf8_highlight_sliding_window_and_cjk_boundaries() {
    use rangefind::highlight::{find_match_ranges, highlight_term_set, highlight_text};

    let text = "Café Montréal — 東京都中央区で美術館を見る — Alain-Fournier";
    let terms = highlight_term_set("cafe alain 東京", "", None);
    let ranges = find_match_ranges(text, &terms, None);
    assert!(ranges.len() >= 2, "expected matches in {text:?}, got {ranges:?}");

    let snippet = highlight_text(text, &terms, Some(24.0), None).expect("highlight");
    assert!(!snippet.text.is_empty() && !snippet.ranges.is_empty(), "snippet={snippet:?}");
}

/// Regression for Bug #1: `ShardedEngine::search` defers hydration across
/// multiple shards (`includeResults: false`), then calls `hydrate_rows`.
/// When a child shard is a `GenerationalEngine`, `hydrate_rows` requires
/// `context.generation` — which requires `GenerationalEngine::search` to
/// emit `generation` on lean rows and `ShardedEngine::search` to group by
/// `(shard, generation)` and pass `context.generation`.
#[test]
fn sharded_deferred_hydration_handles_generational_shards() {
    let Some(gen_base) = index_base("generations") else { return };
    let gen_dir = Path::new(gen_base.trim_end_matches('/'));

    // First verify direct GenerationalEngine::search with includeResults: false
    // emits lean rows carrying index, score, and generation.
    let gen_engine = Engine::open_blocking(Rc::new(FileTransport::new()), &gen_base, EngineOptions::default()).expect("open generations");
    let lean = gen_engine.call_blocking("search", json!({ "q": "museum", "size": 5, "includeResults": false })).expect("lean search");
    let lean_rows = lean["results"].as_array().expect("lean results");
    assert!(!lean_rows.is_empty(), "expected museum hits in generations fixture");
    for row in lean_rows {
        assert!(row.get("index").is_some(), "missing index in lean row: {row}");
        assert!(row.get("score").is_some(), "missing score in lean row: {row}");
        assert!(row.get("generation").is_some(), "missing generation in lean row: {row}");
        assert!(row.get("title").is_none(), "lean row should not be hydrated: {row}");
    }

    // Now wrap two copies of the generational fixture behind a synthetic
    // sharded root manifest served through HostTransport so defer_hydrate=true.
    let root_url = "virtual://sharded-gen/";
    let root_manifest = json!({
        "format": "rangefind-sharded-v1",
        "built_at": "2026-12-28T00:00:00Z",
        "features": { "shards": true },
        "total": 1900,
        "shards": [
            { "id": "genA", "path": "shards/genA/", "manifest": "manifest.min.json", "total": 950 },
            { "id": "genB", "path": "shards/genB/", "manifest": "manifest.min.json", "total": 950 }
        ]
    });
    let root_bytes = Bytes::new(serde_json::to_vec(&root_manifest).unwrap());

    let transport = Rc::new(HostTransport::new());
    let runtime = Runtime::new();
    let dyn_transport: Rc<dyn Transport> = transport.clone();
    let inner = runtime.clone();
    let serve_virtual = |transport: &HostTransport| {
        for (id, request) in transport.take_requests() {
            let url = request.url.replace('\\', "/");
            if url == "virtual://sharded-gen/manifest.min.json" {
                transport.complete(id, Ok(FetchResponse::Ok(vec![root_bytes.clone()])));
                continue;
            }
            let mapped = if let Some(rest) = url.strip_prefix("virtual://sharded-gen/shards/genA/") {
                gen_dir.join(rest)
            } else if let Some(rest) = url.strip_prefix("virtual://sharded-gen/shards/genB/") {
                gen_dir.join(rest)
            } else {
                transport.complete(id, Ok(FetchResponse::Missing));
                continue;
            };
            let response = match std::fs::read(&mapped) {
                Err(_) => Ok(FetchResponse::Missing),
                Ok(data) if request.ranges.is_empty() => Ok(FetchResponse::Ok(vec![Bytes::new(data)])),
                Ok(data) => Ok(FetchResponse::Ok(
                    request
                        .ranges
                        .iter()
                        .map(|range| {
                            let start = (range.offset as usize).min(data.len());
                            let end = (start + range.length as usize).min(data.len());
                            Bytes::new(data[start..end].to_vec())
                        })
                        .collect(),
                )),
            };
            transport.complete(id, response);
        }
    };

    let opened = runtime.start(async move { Engine::open_with_runtime(dyn_transport, root_url, EngineOptions::default(), inner).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_virtual(&transport);
        if opened.is_settled() {
            break;
        }
    }
    let sharded = opened.peek().expect("open settled").expect("open ok");

    let search_engine = sharded.clone();
    let promise = runtime.start(async move { search_engine.search(json!({ "q": "museum", "size": 5 })).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_virtual(&transport);
        if promise.is_settled() {
            break;
        }
    }
    let result = promise.peek().expect("search settled").expect("sharded search over generational shards should succeed");
    let rows = result["results"].as_array().expect("results array");
    assert!(!rows.is_empty(), "expected hydrated hits");
    for row in rows {
        assert!(row.get("id").is_some(), "expected hydrated id: {row}");
        assert!(row.get("shard").is_some(), "expected shard stamp: {row}");
        assert!(row.get("generation").is_some(), "expected generation stamp: {row}");
    }
}

/// Regression for Bug #2: when `lazy_manifests.doc_values_v2` fails with a
/// transient error and there is no `lazy_manifests.doc_values` JSON fallback,
/// `ensure_doc_values_manifest()` must NOT swallow the error and cache
/// `Ok(None)` (which permanently poisoned the shard into 404ing `codes.bin.gz`).
#[test]
fn doc_values_v2_transient_error_is_not_cached_as_none_or_codes_fallback() {
    let Some(base) = index_base("blocks") else { return };
    let base_dir = Path::new(base.trim_end_matches('/'));
    let raw_manifest: Value = serde_json::from_slice(&std::fs::read(base_dir.join("manifest.min.json")).unwrap()).unwrap();
    let mut stripped = raw_manifest.clone();
    let dv_v2_rel = stripped["lazy_manifests"]["doc_values_v2"].as_str().unwrap().to_string();
    if let Some(lazy) = stripped["lazy_manifests"].as_object_mut() {
        lazy.remove("doc_values");
        lazy.remove("filter_bitmaps");
    }
    let stripped_bytes = Bytes::new(serde_json::to_vec(&stripped).unwrap());

    let transport = Rc::new(HostTransport::new());
    let runtime = Runtime::new();
    let dyn_transport: Rc<dyn Transport> = transport.clone();
    let inner = runtime.clone();
    let base_clone = base.clone();

    let failed_dv_once = Cell::new(false);
    let requested_codes = Cell::new(false);
    let serve_custom = |transport: &HostTransport, fail_dv: bool| {
        for (id, request) in transport.take_requests() {
            let url = request.url.replace('\\', "/");
            if url.ends_with("/codes.bin.gz") {
                requested_codes.set(true);
                transport.complete(id, Ok(FetchResponse::Missing));
                continue;
            }
            if url.ends_with("/manifest.min.json") {
                transport.complete(id, Ok(FetchResponse::Ok(vec![stripped_bytes.clone()])));
                continue;
            }
            if fail_dv && !failed_dv_once.get() && url.ends_with(&dv_v2_rel) {
                failed_dv_once.set(true);
                transport.complete(id, Err(rangefind::error::Error::new("transient 503 on doc_values_v2")));
                continue;
            }
            let response = match std::fs::read(&request.url) {
                Err(_) => Ok(FetchResponse::Missing),
                Ok(data) if request.ranges.is_empty() => Ok(FetchResponse::Ok(vec![Bytes::new(data)])),
                Ok(data) => Ok(FetchResponse::Ok(
                    request
                        .ranges
                        .iter()
                        .map(|range| {
                            let start = (range.offset as usize).min(data.len());
                            let end = (start + range.length as usize).min(data.len());
                            Bytes::new(data[start..end].to_vec())
                        })
                        .collect(),
                )),
            };
            transport.complete(id, response);
        }
    };

    let opened = runtime.start(async move { Engine::open_with_runtime(dyn_transport, &base_clone, EngineOptions::default(), inner).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_custom(&transport, false);
        if opened.is_settled() {
            break;
        }
    }
    let engine = opened.peek().expect("open settled").expect("open ok");

    // First filtered query hits transient doc_values_v2 failure.
    let e1 = engine.clone();
    let p1 = runtime.start(async move { e1.search(json!({ "q": "", "size": 5, "filters": { "numbers": { "year": { "min": 2000 } } } })).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_custom(&transport, true);
        if p1.is_settled() {
            break;
        }
    }
    assert!(failed_dv_once.get(), "test must actually trigger doc_values_v2 fetch");
    assert!(!requested_codes.get(), "must never fall back to codes.bin.gz when doc_values_v2 fails");
    let err1 = p1.peek().expect("p1 settled").expect_err("first search must surface doc_values_v2 error");
    assert!(err1.message().contains("transient 503"), "unexpected error: {}", err1.message());

    // Second filtered query must retry doc_values_v2 and succeed (slot not poisoned).
    let e2 = engine.clone();
    let p2 = runtime.start(async move { e2.search(json!({ "q": "", "size": 5, "filters": { "numbers": { "year": { "min": 2000 } } } })).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_custom(&transport, false);
        if p2.is_settled() {
            break;
        }
    }
    assert!(!requested_codes.get(), "retry must never request codes.bin.gz");
    let ok2 = p2.peek().expect("p2 settled").expect("second search must retry and succeed");
    assert!(ok2["results"].as_array().is_some(), "expected results array");
}

/// Regression: when `rankPrior` is active, `execute_boosted_search` sets
/// `includeResults: false` on the inner search. Previously,
/// `try_address_authority_fast_path` returned `total: N, results: []`, causing
/// `execute_boosted_search` to drop all exact address hits!
#[test]
fn rank_prior_preserves_address_authority_exact() {
    let Some(base) = index_base("address") else { return };
    let base_dir = Path::new(base.trim_end_matches('/'));
    let mut manifest: Value = serde_json::from_slice(&std::fs::read(base_dir.join("manifest.min.json")).unwrap()).unwrap();
    manifest["rankPrior"] = json!({ "field": "prominence", "boost": 0.5, "overfetch": 4 });
    let manifest_bytes = Bytes::new(serde_json::to_vec(&manifest).unwrap());

    let transport = Rc::new(HostTransport::new());
    let runtime = Runtime::new();
    let dyn_transport: Rc<dyn Transport> = transport.clone();
    let inner = runtime.clone();
    let base_clone = base.clone();
    let serve_custom = |transport: &HostTransport| {
        for (id, request) in transport.take_requests() {
            let url = request.url.replace('\\', "/");
            if url.ends_with("/manifest.min.json") {
                transport.complete(id, Ok(FetchResponse::Ok(vec![manifest_bytes.clone()])));
                continue;
            }
            let response = match std::fs::read(&request.url) {
                Err(_) => Ok(FetchResponse::Missing),
                Ok(data) if request.ranges.is_empty() => Ok(FetchResponse::Ok(vec![Bytes::new(data)])),
                Ok(data) => Ok(FetchResponse::Ok(
                    request
                        .ranges
                        .iter()
                        .map(|range| {
                            let start = (range.offset as usize).min(data.len());
                            let end = (start + range.length as usize).min(data.len());
                            Bytes::new(data[start..end].to_vec())
                        })
                        .collect(),
                )),
            };
            transport.complete(id, response);
        }
    };

    let opened = runtime.start(async move { Engine::open_with_runtime(dyn_transport, &base_clone, EngineOptions::default(), inner).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_custom(&transport);
        if opened.is_settled() {
            break;
        }
    }
    let engine = opened.peek().expect("open settled").expect("open ok");

    // 1. Direct includeResults: false must return lean { index, score } rows, not [].
    let e_lean = engine.clone();
    let p_lean = runtime.start(async move { e_lean.search(json!({ "q": "350 Fifth Ave. New York", "size": 5, "includeResults": false })).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_custom(&transport);
        if p_lean.is_settled() {
            break;
        }
    }
    let lean = p_lean.peek().expect("lean settled").expect("lean ok");
    assert!(lean["total"].as_u64().unwrap_or(0) > 0, "expected addressAuthorityExact total > 0: {lean}");
    let lean_rows = lean["results"].as_array().expect("lean results array");
    assert!(!lean_rows.is_empty(), "includeResults:false on addressAuthorityExact must return lean rows: {lean}");
    assert!(lean_rows[0].get("index").is_some() && lean_rows[0].get("score").is_some());

    // 2. Normal search with rankPrior active must return hydrated exact address hits.
    let e_full = engine.clone();
    let p_full = runtime.start(async move { e_full.search(json!({ "q": "350 Fifth Ave. New York", "size": 5 })).await });
    for _ in 0..1000 {
        runtime.run_until_stalled();
        serve_custom(&transport);
        if p_full.is_settled() {
            break;
        }
    }
    let full = p_full.peek().expect("full settled").expect("full ok");
    assert_eq!(full["stats"]["plannerLane"], "addressAuthorityExact", "expected addressAuthorityExact lane: {full}");
    let rows = full["results"].as_array().expect("full results array");
    assert!(!rows.is_empty(), "rankPrior must preserve addressAuthorityExact results: {full}");
    assert!(rows[0].get("id").is_some(), "expected hydrated doc: {}", rows[0]);
}

/// Regression: `ShardedEngine` exposes `authorityFuzzyLookup` and uses it on
/// `no-shard-support` typo queries to route directly to the winning shard(s)
/// instead of retrying all shards and ranking obscure low-weight hits first.
#[test]
fn sharded_root_authority_fuzzy_typo_routes_to_single_shard() {
    let Some(base) = index_base("sharded") else { return };
    let engine = Engine::open_blocking(Rc::new(FileTransport::new()), &base, EngineOptions::default()).expect("open sharded");

    let fuzzy = engine
        .call_blocking("authorityFuzzyLookup", json!({ "surface": "librery island", "size": 5 }))
        .expect("authorityFuzzyLookup call should succeed");
    let matches = fuzzy["matches"].as_array().expect("fuzzy matches array");
    assert!(!matches.is_empty(), "expected fuzzy match for 'librery island': {fuzzy}");
    assert_eq!(matches[0]["text"], "library island", "expected 'library island' first: {matches:?}");
    assert_eq!(matches[0]["editDistance"], 1);
    assert_eq!(matches[0]["shards"], json!(["quebec"]));

    let res = engine.call_blocking("search", json!({ "q": "librery island", "size": 5, "typo": true })).expect("search ok");
    assert_eq!(res["correctedQuery"], "library island", "expected correctedQuery: {res}");
    assert_eq!(res["stats"]["shardsQueried"], 1, "expected single-shard routing: {}", res["stats"]);
    assert!(!res["results"].as_array().unwrap().is_empty(), "expected results: {res}");
}
