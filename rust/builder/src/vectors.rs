//! A single cosine cluster for small sites. Every query scores all rows.
//! Both the cluster page and fixed-width refine lane use full dimensions.
use crate::{
    path,
    storage::{gzip, ints, number, string, Archive},
    Config,
};
use anyhow::{ensure, Context, Result};
use rangefind::{
    codec::{
        binary::{VECTOR_CLUSTER_PAGE_MAGIC, VECTOR_ROOT_MAGIC},
        object_store::sha256_hex,
    },
    util::bytes::hex,
    vector::{normalize_vector, vector_from_value, VECTOR_CLUSTER_PAGE_FORMAT, VECTOR_ROOT_FORMAT},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs, path::Path};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorField {
    pub name: String,
    #[serde(default)]
    pub path: String,
    pub dims: usize,
}

fn quantize(vector: &[f32]) -> (f32, Vec<u8>) {
    let peak = vector.iter().fold(0f32, |x, v| x.max(v.abs()));
    let scale = if peak > 0. { peak / 127. } else { 1. };
    let codes = vector
        .iter()
        .map(|v| (v / scale).round() as i8 as u8)
        .collect();
    (scale, codes)
}

pub fn index(rows: &[Value], c: &Config, out: &Path, m: &mut Value) -> Result<()> {
    for (n, f) in c.vectors.iter().enumerate() {
        let dims = f.dims;
        ensure!(
            !f.name.is_empty() && m["vectors"]["fields"].get(&f.name).is_none(),
            "missing or duplicate vector field name"
        );
        ensure!(
            (1..=65535).contains(&dims) && rows.len() <= (64 << 20) / (dims + 12),
            "invalid or excessive vector dimensions"
        );
        let prefix = format!("vectors/{n}");
        let pack_dir = format!("{prefix}/packs");
        let refine_dir = format!("{prefix}/refine");
        fs::create_dir_all(out.join(&refine_dir))?;
        let mut page = VECTOR_CLUSTER_PAGE_MAGIC.to_vec();
        number(&mut page, 1);
        string(&mut page, &f.name);
        ints(&mut page, &[0, dims, rows.len()]);
        // Both document IDs and refine ordinals follow input order.
        for _ in 0..2 {
            for i in 0..rows.len() {
                page.extend((i as u32).to_le_bytes());
            }
        }
        let mut data = Vec::new();
        let mut mean = vec![0f32; dims];
        let per_pack = (c.pack_bytes / (dims + 4)).max(1);
        let mut files = Vec::new();
        let mut refine = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            let value = path(row, &f.path, &f.name);
            let vector=vector_from_value(value,dims).and_then(normalize_vector)
                .with_context(||format!("invalid {} vector at document {} (expected {dims} finite dimensions and nonzero norm)",f.name,i+1))?;
            for (v, x) in mean.iter_mut().zip(&vector) {
                *v += *x;
            }
            let (scale, codes) = quantize(&vector);
            page.extend(scale.to_le_bytes());
            refine.extend(scale.to_le_bytes());
            refine.extend(&codes);
            data.extend(codes);
            if (i + 1) % per_pack == 0 || i + 1 == rows.len() {
                let file = format!("{:04}.{}.bin", files.len(), &sha256_hex(&refine)[..24]);
                fs::write(out.join(&refine_dir).join(&file), &refine)?;
                files.push(file);
                refine.clear();
            }
        }
        page.extend(data);
        let mut packs = Archive::new(out.join(&pack_dir), c.pack_bytes)?;
        let ptr = packs.insert(&page)?;
        let names = packs.finish()?;
        let mut root = VECTOR_ROOT_MAGIC.to_vec();
        number(&mut root, 1);
        string(&mut root, &f.name);
        string(&mut root, "cosine");
        ints(&mut root, &[dims, dims, rows.len()]);
        for d in 0..dims {
            number(&mut root, d);
        }
        number(&mut root, 1);
        string(&mut root, &names[0]);
        number(&mut root, 1);
        let (scale, codes) = quantize(&normalize_vector(mean).unwrap_or_else(|| vec![0.; dims]));
        root.extend(scale.to_le_bytes());
        root.extend(codes);
        ints(
            &mut root,
            &[
                rows.len(),
                ptr.file,
                ptr.at,
                ptr.length,
                ptr.length,
                ptr.raw,
            ],
        );
        string(&mut root, "sha256");
        string(&mut root, &hex(&ptr.digest));
        ints(&mut root, &[dims + 4, per_pack, files.len()]);
        for file in files {
            string(&mut root, &file);
        }
        let zipped = gzip(&root)?;
        let file = format!("{prefix}/root.{}.bin.gz", &sha256_hex(&zipped)[..24]);
        fs::write(out.join(&file), zipped)?;
        m["vectors"]["fields"][&f.name] = json!({"name":f.name,"metric":"cosine","dims":dims,"count":rows.len(),
            "format":VECTOR_ROOT_FORMAT,"page_format":VECTOR_CLUSTER_PAGE_FORMAT,"directory":{"file":file},
            "pack_dir":pack_dir,"refine_pack_dir":refine_dir});
    }
    Ok(())
}
