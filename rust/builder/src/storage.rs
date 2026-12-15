//! Binary formats consumed by rangefind::codec. Files contain individually
//! checksummed gzip members, so a request can fetch just one member.
use anyhow::{ensure, Result};
use flate2::{write::GzEncoder, Compression};
use rangefind::codec::{binary::*, object_store::sha256_hex};
use rangefind::util::bytes::hex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

pub fn number(bytes: &mut Vec<u8>, mut n: usize) {
    loop {
        let low = (n & 127) as u8;
        n >>= 7;
        bytes.push(if n == 0 { low } else { low | 128 });
        if n == 0 {
            return;
        }
    }
}
pub fn ints(bytes: &mut Vec<u8>, values: &[usize]) {
    for &n in values {
        number(bytes, n);
    }
}
pub fn string(bytes: &mut Vec<u8>, s: &str) {
    number(bytes, s.len());
    bytes.extend(s.as_bytes());
}
pub fn gzip(raw: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(raw)?;
    Ok(encoder.finish()?)
}

pub struct Member {
    pub file: usize,
    pub at: usize,
    pub length: usize,
    pub raw: usize,
    pub digest: [u8; 32],
}

pub struct Archive {
    folder: PathBuf,
    limit: usize,
    bytes: Vec<u8>,
    names: Vec<String>,
}
impl Archive {
    pub fn new(folder: PathBuf, limit: usize) -> Result<Self> {
        fs::create_dir_all(&folder)?;
        Ok(Self {
            folder,
            limit,
            bytes: Vec::new(),
            names: Vec::new(),
        })
    }
    fn seal(&mut self) -> Result<()> {
        if !self.bytes.is_empty() {
            let name = format!(
                "{:04}.{}.bin.gz",
                self.names.len(),
                &sha256_hex(&self.bytes)[..24]
            );
            fs::write(self.folder.join(&name), &self.bytes)?;
            self.names.push(name);
            self.bytes.clear();
        }
        Ok(())
    }
    pub fn insert(&mut self, data: &[u8]) -> Result<Member> {
        let member = gzip(data)?;
        if self.bytes.len() + member.len() > self.limit {
            self.seal()?;
        }
        let ptr = Member {
            file: self.names.len(),
            at: self.bytes.len(),
            length: member.len(),
            raw: data.len(),
            digest: Sha256::digest(&member).into(),
        };
        self.bytes.extend(member);
        Ok(ptr)
    }
    pub fn finish(mut self) -> Result<Vec<String>> {
        self.seal()?;
        Ok(self.names)
    }
}

pub fn documents(out: &Path, rows: &[Value], limit: usize) -> Result<Value> {
    let mut archive = Archive::new(out.join("docs/packs"), limit)?;
    let mut table = DOC_POINTER_PAGE_MAGIC.to_vec();
    ints(&mut table, &[1, rows.len(), 4, 4, 4, 4, 32, 48]);
    let data_offset = table.len();
    for row in rows {
        let item = archive.insert(&serde_json::to_vec(row)?)?;
        for field in [item.file, item.at, item.length, item.raw] {
            table.extend(u32::try_from(field)?.to_le_bytes());
        }
        table.extend(item.digest);
    }
    let files = archive.finish()?;
    let hash = sha256_hex(&table);
    let path = format!("docs/pointers.{}.bin", &hash[..24]);
    fs::write(out.join(&path), table)?;
    Ok(json!({
        "storage":"range-pack-v1","compression":"gzip-member","packs":files.len(),
        "pointers":{"format":"rfdocptr-v1","version":1,"file":path,"content_hash":hash,
          "pack_table":files,"dataOffset":data_offset,"count":rows.len(),"recordBytes":48,"checksum_bytes":32,
          "widths":{"pack":4,"offset":4,"length":4,"logicalLength":4}}
    }))
}

pub fn directory(
    out: &Path,
    lane: &str,
    keys: Vec<(String, Member)>,
    files: Vec<String>,
) -> Result<Value> {
    let folder = out.join(lane).join("directory-pages");
    fs::create_dir_all(&folder)?;
    const PAGE: usize = 512;
    let mut root = DIRECTORY_ROOT_MAGIC.to_vec();
    // A zero-length Bloom filter is valid. The sorted page boundaries
    // and exact key lookups are authoritative.
    ints(
        &mut root,
        &[2, keys.len(), keys.len().div_ceil(PAGE), 0, 0, 0],
    );
    for (n, chunk) in keys.chunks(PAGE).enumerate() {
        let mut page = DIRECTORY_PAGE_MAGIC.to_vec();
        ints(&mut page, &[2, chunk.len()]);
        for (key, member) in chunk {
            ensure!(member.file < files.len(), "invalid archive reference");
            number(&mut page, 0);
            string(&mut page, key);
            ints(
                &mut page,
                &[member.file, member.at, member.length, member.raw],
            );
            string(&mut page, "sha256");
            string(&mut page, &hex(&member.digest));
        }
        let zipped = gzip(&page)?;
        let file = format!("{n:04}.{}.bin.gz", &sha256_hex(&zipped)[..24]);
        fs::write(folder.join(&file), zipped)?;
        string(&mut root, &chunk[0].0);
        string(&mut root, &chunk[chunk.len() - 1].0);
        string(&mut root, &file);
        ints(&mut root, &[chunk.len(), page.len()]);
    }
    let encoded = gzip(&root)?;
    let hash = sha256_hex(&encoded);
    let root_file = format!("{lane}/directory-root.{}.bin.gz", &hash[..24]);
    fs::write(out.join(&root_file), encoded)?;
    Ok(
        json!({"format":"rfdir-v2","version":2,"root":root_file,"root_hash":hash,
        "pages":format!("{lane}/directory-pages/"),"pack_table":files,"entries":keys.len(),"page_files":keys.len().div_ceil(PAGE)}),
    )
}
