use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread;

#[test]
fn ranges_reassemble_in_request_and_part_order() {
    let requests = [
        json!({"url":"https://example.org/a","ranges":[[11,5],[0,5],[0,5]]}),
        json!({"url":"https://example.org/a","ranges":[[4,6]]}),
        json!({"url":"https://example.org/b","ranges":[[3,4]]}),
        json!({"url":"https://example.org/a","ranges":[]}),
    ];
    let calls = AtomicUsize::new(0);
    let replies = batch(&requests, |url, span| {
        calls.fetch_add(1, Relaxed);
        match (url, span) {
            ("https://example.org/a", Some((0, 16))) => Ok((0..16).collect()),
            ("https://example.org/b", Some((3, 4))) => Ok(vec![42; 4]),
            ("https://example.org/a", None) => Ok(vec![99; 16]),
            _ => Err("unexpected".into()),
        }
    });
    assert_eq!(calls.load(Relaxed), 3);
    assert_eq!(
        replies,
        vec![
            Ok(vec![(11..16).collect(), (0..5).collect(), (0..5).collect()]),
            Ok(vec![(4..10).collect()]),
            Ok(vec![vec![42; 4]]),
            Ok(vec![vec![99; 16]])
        ]
    );
}

#[test]
fn errors_are_isolated_and_keep_original_priority() {
    let requests = [
        json!({"url":"https://example.org/a","ranges":[[10,10]]}),
        json!({"url":"https://example.org/a","ranges":[[0,10]]}),
        json!({"url":"https://example.org/b","ranges":[[50,5],[0,5]]}),
        json!({"url":"https://example.org/c","ranges":[[u64::MAX,2]]}),
        json!({"url":"https://example.org/d","ranges":[[2,0]]}),
        json!({"url":"https://example.org/e","ranges":[[2,null]]}),
        json!({"url":"https://example.org/f","ranges":[[0,5],[5,5]]}),
    ];
    let calls = AtomicUsize::new(0);
    let replies = batch(&requests, |_, span| {
        calls.fetch_add(1, Relaxed);
        match span {
            Some((0, 20)) => Err("Invalid Range response (416 Range Not Satisfiable)".into()),
            Some((10, 10)) => Ok(vec![1; 10]),
            Some((0, 10)) => Err("missing".into()),
            Some((u64::MAX, 2)) => Err("overflow".into()),
            Some((2, 0)) => Err("zero".into()),
            Some((50, 5)) => Err("first".into()),
            _ => Err("wrong read".into()),
        }
    });
    assert_eq!(
        replies,
        vec![
            Ok(vec![vec![1; 10]]),
            Err("missing".into()),
            Err("first".into()),
            Err("overflow".into()),
            Err("zero".into()),
            Err("Invalid length".into()),
            Err("missing".into())
        ]
    );
    assert_eq!(calls.load(Relaxed), 8);
}

#[test]
fn transient_failure_does_not_fan_out() {
    let calls = AtomicUsize::new(0);
    let requests = vec![json!({"url":"https://example.org/a","ranges":[[0,5]]}); 8];
    let replies = batch(&requests, |_, _| {
        calls.fetch_add(1, Relaxed);
        Err("timeout".into())
    });
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(replies, vec![Err("timeout".to_owned()); 8]);
}

#[test]
fn tight_budgets_and_offline_reads() {
    for (url, ranges) in [
        ("file:///index/a", json!([[0, 10], [10, 10]])),
        ("https://example.org/a", json!([[0, 10], [15, 10]])),
        (
            "https://example.org/b",
            json!([[0, 100000], [105000, 100000]]),
        ),
        (
            "https://example.org/c",
            json!([[0, 200000], [200000, 200000]]),
        ),
    ] {
        let calls = AtomicUsize::new(0);
        let replies = batch(&[json!({"url":url,"ranges":ranges})], |_, span| {
            calls.fetch_add(1, Relaxed);
            Ok(vec![0; span.unwrap().1 as usize])
        });
        assert_eq!(calls.load(Relaxed), 2);
        assert!(replies[0].is_ok());
    }
    assert_eq!(window(&vec![json!({"ranges":[[0,4096]]}); 100]), 32);
    assert_eq!(window(&vec![json!({"ranges":[[0,262144]]}); 100]), 8);
    assert_eq!(window(&vec![json!({"ranges":[]}); 100]), WORKERS);
}

#[test]
#[ignore = "Loopback HTTP benchmark with 20 ms delay per GET"]
fn bench_mobile_pack() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::{TcpListener, TcpStream},
        time::{Duration, Instant},
    };
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = server.local_addr().unwrap();
    let url = format!("http://{address}/pack");
    let source = crate::io::Source::new(&format!("http://{address}/")).unwrap();
    let (reads, bytes, active, peak) = (
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    let serve = |mut socket: TcpStream| {
        let headers = BufReader::new(&socket)
            .lines()
            .map(Result::unwrap)
            .take_while(|line| !line.is_empty())
            .map(|line| line.to_lowercase())
            .collect::<Vec<_>>();
        let interval = headers
            .iter()
            .find_map(|line| line.strip_prefix("range: bytes="))
            .unwrap();
        let (a, b) = interval.split_once('-').unwrap();
        let (a, b) = (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap());
        let data: Vec<_> = (a..=b).map(|i| i as u8).collect();
        reads.fetch_add(1, Relaxed);
        bytes.fetch_add(data.len(), Relaxed);
        peak.fetch_max(active.fetch_add(1, Relaxed) + 1, Relaxed);
        thread::sleep(Duration::from_millis(20));
        active.fetch_sub(1, Relaxed);
        write!(socket,"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {interval}/1048576\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",data.len()).unwrap();
        socket.write_all(&data).unwrap();
    };
    let done = std::sync::atomic::AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for socket in server.incoming() {
                let socket = socket.unwrap();
                if done.load(Relaxed) {
                    break;
                }
                scope.spawn(move || serve(socket));
            }
        });
        // Andorra restaurant's document page pack (20 results).
        let spans = [
            (17606, 16571),
            (35001, 9692),
            (57897, 11626),
            (76801, 10789),
            (88452, 7726),
            (102836, 7853),
            (116765, 9835),
            (132021, 1946),
            (148773, 1537),
            (158560, 3678),
            (226491, 728),
            (260347, 947),
            (434604, 10184),
            (494484, 1069),
            (546716, 1209),
            (594602, 1217),
            (974022, 1015),
        ];
        let multi = [json!({"url":url,"ranges":spans})];
        let singles: Vec<_> = spans
            .iter()
            .map(|range| json!({"url":url,"ranges":[range]}))
            .collect();
        let mut failed = false;
        for mode in [
            "serial multi-range",
            "six-wide singles",
            "optimized singles",
            "optimized multi-range",
        ] {
            let start = Instant::now();
            let result: Result<Vec<_>, _> = match mode {
                "serial multi-range" => spans.iter().map(|&r| source.read(&url, Some(r))).collect(),
                "six-wide singles" => spans
                    .chunks(WORKERS)
                    .flat_map(|chunk| {
                        thread::scope(|s| {
                            let jobs: Vec<_> = chunk
                                .iter()
                                .map(|r| s.spawn(|| source.read(&url, Some(*r))))
                                .collect();
                            jobs.into_iter()
                                .map(|j| j.join().unwrap())
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect(),
                "optimized singles" => {
                    let src = &source;
                    let rt_replies = crate::io::block_on(batch_async(
                        &singles,
                        |url, r| async move { src.read_async(&url, r, None).await },
                        None,
                    ));
                    rt_replies
                        .into_iter()
                        .map(|reply| reply.map(|mut parts| parts.remove(0)))
                        .collect()
                }
                _ => {
                    let src = &source;
                    crate::io::block_on(batch_async(
                        &multi,
                        |url, r| async move { src.read_async(&url, r, None).await },
                        None,
                    ))
                    .pop()
                    .unwrap()
                }
            };
            let elapsed = start.elapsed();
            let expected: Vec<Vec<u8>> = spans
                .iter()
                .map(|&(a, n)| (a..a + n).map(|x| x as u8).collect())
                .collect();
            let max = peak.swap(0, Relaxed);
            eprintln!(
                "{mode}: {elapsed:?}, {} GETs, {} bytes, peak {max}",
                reads.swap(0, Relaxed),
                bytes.swap(0, Relaxed)
            );
            failed |= result != Ok(expected) || max > WORKERS;
        }
        done.store(true, Relaxed);
        TcpStream::connect(address).unwrap();
        assert!(!failed);
    });
}

#[test]
fn large_range_leaves_room_for_cache_metadata() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
    };
    // Berlin suggestion pack. With geometric buffer growth this used all
    // 2 MiB, so selecting the suggestion made a second GET inside this span.
    const SIZE: usize = 1_142_849;
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/", server.local_addr().unwrap());
    let source = crate::io::Source::new(&base).unwrap();
    let worker = thread::spawn(move || {
        let (mut socket, _) = server.accept().unwrap();
        for line in BufReader::new(&socket).lines() {
            if line.unwrap().is_empty() {
                break;
            }
        }
        write!(socket, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{SIZE}\r\nContent-Length: {SIZE}\r\nConnection: close\r\n\r\n", SIZE - 1).unwrap();
        socket.write_all(&vec![42; SIZE]).unwrap();
    });
    let data = source.read("pack", Some((0, SIZE as u64))).unwrap();
    worker.join().unwrap();
    assert_eq!(data.len(), SIZE);
    assert!(data.capacity() < 2 * 1024 * 1024 - 1024);
}
