//! Streaming snapshot comparison. Respect duplicate ids, ordered output
//! and concatenated gzip members. Only the caller publishes the .tmp file.
use crate::err;
use flate2::read::MultiGzDecoder;
use napi::Result;
use napi_derive::napi;
use serde::Deserialize;
use std::{
    borrow::Cow,
    collections::HashMap,
    fs::File,
    io::{BufRead, BufReader, BufWriter, Read, Write},
};
use xxhash_rust::xxh3::{xxh3_128, xxh3_64};

#[derive(Deserialize)]
struct Document<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
}

#[napi(object)]
pub struct Delta {
    pub fresh: u32,
    pub added: u32,
    pub changed: u32,
    pub deleted: u32,
}
fn lines(
    path: &str,
    compressed: bool,
    mut visit: impl FnMut(u128, u64, &[u8]) -> Result<()>,
) -> Result<()> {
    let f = File::open(path).map_err(err)?;
    let r: Box<dyn Read> = if compressed {
        Box::new(MultiGzDecoder::new(f))
    } else {
        Box::new(f)
    };
    let mut input = BufReader::with_capacity(256 * 1024, r);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        if input.read_until(b'\n', &mut buf).map_err(err)? == 0 {
            break;
        }
        if buf.last() == Some(&b'\n') {
            buf.pop();
        }
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        if buf.is_empty() {
            continue;
        }
        let doc: Document = serde_json::from_slice(&buf).map_err(err)?;
        if doc.id.is_empty() {
            return Err(err("Missing document id"));
        }
        visit(xxh3_128(doc.id.as_bytes()), xxh3_64(&buf), &buf)?;
    }
    Ok(())
}

#[napi]
pub fn corpus_delta(snapshot: String, fresh: String, temporary: String) -> Result<Delta> {
    // Split the table to bound instantaneous allocation while growing it.
    let mut old: Vec<HashMap<u128, u64>> = (0..256).map(|_| HashMap::new()).collect();
    lines(&snapshot, true, |id, digest, _| {
        old[id as u8 as usize].insert(id, digest);
        Ok(())
    })?;
    let mut out = BufWriter::with_capacity(256 * 1024, File::create(temporary).map_err(err)?);
    let mut stats = Delta {
        fresh: 0,
        added: 0,
        changed: 0,
        deleted: 0,
    };
    lines(&fresh, fresh.ends_with(".gz"), |id, digest, line| {
        stats.fresh = stats
            .fresh
            .checked_add(1)
            .ok_or_else(|| err("Too many documents"))?;
        match old[id as u8 as usize].remove(&id) {
            None => stats.added += 1,
            Some(n) if n == digest => return Ok(()),
            Some(_) => stats.changed += 1,
        }
        out.write_all(line).map_err(err)?;
        out.write_all(b"\n").map_err(err)?;
        Ok(())
    })?;
    out.flush().map_err(err)?;
    stats.deleted = u32::try_from(old.iter().map(HashMap::len).sum::<usize>()).map_err(err)?;
    Ok(stats)
}
