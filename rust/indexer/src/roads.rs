//! Decode a PBF twice per region, once for candidate ways/relations and
//! once for referenced nodes. Profiles replay bounded compressed frames.
//! Access rules, penalties, restrictions and geometry stay in the existing
//! extractor. The spool is temporary, never an input to the public runtime.
use crate::err;
use napi::{bindgen_prelude::Buffer, Result};
use napi_derive::napi;
use osmpbf::{BlobDecode, BlobReader, RelMemberType};
use roaring::RoaringTreemap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};

const MAGIC: &[u8; 8] = b"RFROAD01";
const MAX: usize = 128 * 1024 * 1024;
fn word(b: &mut Vec<u8>, v: usize) -> Result<()> {
    b.extend(u32::try_from(v).map_err(err)?.to_le_bytes());
    Ok(())
}
fn string(b: &mut Vec<u8>, s: &str) -> Result<()> {
    word(b, s.len())?;
    b.extend(s.as_bytes());
    Ok(())
}
fn tags<'a>(b: &mut Vec<u8>, items: impl Iterator<Item = (&'a str, &'a str)>) -> Result<()> {
    let start = b.len();
    word(b, 0)?;
    let mut n = 0u32;
    for (key, value) in items {
        string(b, key)?;
        string(b, value)?;
        n += 1;
    }
    b[start..start + 4].copy_from_slice(&n.to_le_bytes());
    Ok(())
}
fn id(b: &mut Vec<u8>, v: i64) -> Result<()> {
    if v.unsigned_abs() > 9_007_199_254_740_991 {
        return Err(err("Unsafe OSM id"));
    }
    b.extend((v as f64).to_le_bytes());
    Ok(())
}
fn frame(out: &mut impl Write, b: &mut Vec<u8>) -> Result<()> {
    if b.is_empty() {
        return Ok(());
    }
    if b.len() > MAX {
        return Err(err("Oversized road block"));
    }
    let compressed = lz4_flex::compress(b);
    for n in [compressed.len() as u32, b.len() as u32, crc32fast::hash(b)] {
        out.write_all(&n.to_le_bytes()).map_err(err)?;
    }
    out.write_all(&compressed).map_err(err)?;
    b.clear();
    Ok(())
}
fn is_way(key: &str, value: &str) -> bool {
    key == "highway" || (key == "route" && matches!(value, "ferry" | "shuttle_train" | "shuttle"))
}
fn is_relation(key: &str, value: &str) -> bool {
    key == "type"
        && matches!(
            value,
            "route" | "restriction" | "destination_sign" | "connectivity"
        )
}
#[napi(catch_unwind)]
pub fn prepare_roads(input: String, output: String) -> Result<()> {
    let mut out = BufWriter::new(File::create_new(output).map_err(err)?);
    out.write_all(MAGIC).map_err(err)?;
    out.write_all(&[0; 8]).map_err(err)?;
    let mut refs = RoaringTreemap::new();
    let mut buf = Vec::new();
    let mut split = 0;
    let mut blocks = 0;
    for nodes in [false, true] {
        if nodes {
            split = out.stream_position().map_err(err)?;
        }
        for blob in BlobReader::from_path(&input).map_err(err)? {
            let blob = blob.map_err(err)?;
            let BlobDecode::OsmData(block) = blob.decode().map_err(err)? else {
                continue;
            };
            blocks += 1;
            for group in block.groups() {
                if nodes {
                    // Ordering matters for deterministic extraction on mixed blocks.
                    macro_rules! collect_nodes {
                        ($it:expr) => {
                            for n in $it {
                                if refs.contains(n.id() as u64) {
                                    id(&mut buf, n.id())?;
                                    buf.extend(n.nano_lat().to_le_bytes());
                                    buf.extend(n.nano_lon().to_le_bytes());
                                    tags(&mut buf, n.tags())?;
                                    if buf.len() >= 1024 * 1024 {
                                        frame(&mut out, &mut buf)?
                                    }
                                }
                            }
                        };
                    }
                    collect_nodes!(group.dense_nodes());
                    collect_nodes!(group.nodes());
                } else {
                    for way in group.ways() {
                        if !way.tags().any(|(k, v)| is_way(k, v)) {
                            continue;
                        }
                        buf.push(1);
                        id(&mut buf, way.id())?;
                        tags(&mut buf, way.tags())?;
                        word(&mut buf, way.refs().count())?;
                        for r in way.refs() {
                            refs.insert(r as u64);
                            id(&mut buf, r)?;
                        }
                        if buf.len() >= 1024 * 1024 {
                            frame(&mut out, &mut buf)?
                        }
                    }
                    for r in group.relations() {
                        if !r.tags().any(|(k, v)| is_relation(k, v)) {
                            continue;
                        }
                        buf.push(2);
                        id(&mut buf, r.id())?;
                        tags(&mut buf, r.tags())?;
                        word(&mut buf, r.members().count())?;
                        for m in r.members() {
                            buf.push(match m.member_type {
                                RelMemberType::Node => 0,
                                RelMemberType::Way => 1,
                                RelMemberType::Relation => 2,
                            });
                            id(&mut buf, m.member_id)?;
                            string(&mut buf, m.role().map_err(err)?)?;
                        }
                        if buf.len() >= 1024 * 1024 {
                            frame(&mut out, &mut buf)?
                        }
                    }
                }
            }
        }
        frame(&mut out, &mut buf)?;
        out.write_all(&0u32.to_le_bytes()).map_err(err)?;
    }
    if blocks == 0 {
        return Err(err("No OSM data blocks"));
    }
    out.seek(SeekFrom::Start(8)).map_err(err)?;
    out.write_all(&split.to_le_bytes()).map_err(err)?;
    out.flush().map_err(err)
}

fn read_u32(reader: &mut impl Read) -> Result<u32> {
    let mut b = [0; 4];
    reader.read_exact(&mut b).map_err(err)?;
    Ok(u32::from_le_bytes(b))
}
#[napi]
pub struct RoadReader {
    reader: BufReader<File>,
    end: u64,
}
#[napi]
impl RoadReader {
    #[napi(constructor)]
    pub fn new(path: String, nodes: bool) -> Result<Self> {
        let mut f = File::open(path).map_err(err)?;
        let len = f.metadata().map_err(err)?.len();
        let mut b = [0; 8];
        f.read_exact(&mut b).map_err(err)?;
        if &b != MAGIC {
            return Err(err("Invalid road cache"));
        }
        f.read_exact(&mut b).map_err(err)?;
        let split = u64::from_le_bytes(b);
        if split < 20 || split > len.saturating_sub(4) {
            return Err(err("Invalid road cache offset"));
        }
        if nodes {
            f.seek(SeekFrom::Start(split)).map_err(err)?;
        }
        Ok(Self {
            reader: BufReader::new(f),
            end: if nodes { len } else { split },
        })
    }
    #[napi]
    pub fn next_frame(&mut self) -> Result<Option<Buffer>> {
        let n = read_u32(&mut self.reader)? as usize;
        if n == 0 {
            if self.reader.stream_position().map_err(err)? != self.end {
                return Err(err("Short road section"));
            }
            return Ok(None);
        }
        let raw = read_u32(&mut self.reader)? as usize;
        let crc = read_u32(&mut self.reader)?;
        if n > MAX + MAX / 100 || raw > MAX {
            return Err(err("Invalid road frame size"));
        }
        let mut data = vec![0; n];
        self.reader.read_exact(&mut data).map_err(err)?;
        let b = lz4_flex::decompress(&data, raw).map_err(err)?;
        if b.len() != raw || crc32fast::hash(&b) != crc {
            return Err(err("Road frame checksum mismatch"));
        }
        Ok(Some(b.into()))
    }
}
