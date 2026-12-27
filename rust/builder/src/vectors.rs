//! Balanced k-means IVF vector builder emitting `rfvecroot-v2` and
//! `rfveccluster-v2` with coalesced inline full-precision refine rows,
//! variance-ordered dimension permutation, optional FWHT rotation, SQ4 or
//! int8 quantization, `f64` centroid accumulation, and contiguous Zstd packs.
use crate::{
    path,
    storage::{zstd_compress, Archive},
    Config,
};
use anyhow::{bail, ensure, Context, Result};
use rangefind::{
    codec::object_store::xxh3_64,
    pointer::Pointer,
    vector::{
        apply_permutation, encode_vector_cluster_page_v2, encode_vector_root_v2, normalize_vector,
        pack_sq4, pack_sq4_clipped, pack_sq6_clipped, sign_flip_fwht, vector_from_value,
        VectorCluster, VectorEncoding, VectorRefine, VectorRootV2Input,
        VECTOR_CLUSTER_PAGE_V2_FORMAT, VECTOR_ROOT_V2_FORMAT,
    },
};
use rayon::prelude::*;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs, path::Path};

const DEFAULT_HADAMARD_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const KMEANS_ITERS: usize = 8;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorField {
    pub name: String,
    #[serde(default)]
    pub path: String,
    pub dims: usize,
    #[serde(default, alias = "quantization")]
    pub encoding: Option<String>,
    #[serde(default)]
    pub hadamard: Option<bool>,
    #[serde(default)]
    pub clusters: Option<usize>,
    #[serde(default, alias = "inlineRefine")]
    pub inline_refine: Option<bool>,
}

#[inline]
fn quantize_i8(vector: &[f32]) -> (f32, Vec<u8>) {
    let peak = vector.iter().fold(0f32, |x, v| x.max(v.abs()));
    let scale = if peak > 0.0 { peak / 127.0 } else { 1.0 };
    let inv = 1.0 / scale;
    let codes = vector
        .iter()
        .map(|v| (v * inv).round().clamp(-127.0, 127.0) as i8 as u8)
        .collect();
    (scale, codes)
}

#[inline]
fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    let mut sum = 0.0f32;
    for (x, y) in a.iter().zip(b.iter()) {
        sum += x * y;
    }
    sum
}

/// Deterministic variance-ordered dimension permutation over up to 4096 samples.
fn variance_permutation(vectors: &[Vec<f32>], dims: usize) -> Vec<u16> {
    if vectors.len() < 4 || dims <= 1 {
        return (0..dims as u16).collect();
    }
    let step = (vectors.len() / 4096).max(1);
    let mut mean = vec![0.0f64; dims];
    let mut m2 = vec![0.0f64; dims];
    let mut n = 0.0f64;
    for vec in vectors.iter().step_by(step) {
        n += 1.0;
        for d in 0..dims {
            let x = vec[d] as f64;
            let delta = x - mean[d];
            mean[d] += delta / n;
            let delta2 = x - mean[d];
            m2[d] += delta * delta2;
        }
    }
    let mut order: Vec<u16> = (0..dims as u16).collect();
    order.sort_unstable_by(|&a, &b| {
        m2[b as usize]
            .partial_cmp(&m2[a as usize])
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.cmp(&b))
    });
    order
}

/// Deterministic farthest-first + Lloyd balanced k-means over unit-norm vectors
/// using `f64` accumulators to avoid cancellation drift.
fn train_kmeans(
    vectors: &[Vec<f32>],
    dims: usize,
    k: usize,
) -> (Vec<Vec<f32>>, Vec<usize>) {
    let n = vectors.len();
    if k <= 1 || n <= 1 {
        let mut mean = vec![0.0f64; dims];
        for v in vectors {
            for (acc, &x) in mean.iter_mut().zip(v) {
                *acc += x as f64;
            }
        }
        let centroid = normalize_vector(mean.into_iter().map(|v| v as f32).collect())
            .unwrap_or_else(|| vec![0.0f32; dims]);
        return (vec![centroid], vec![0; n]);
    }

    // Deterministic spread seeding (pick maximally dissimilar vector at each step).
    let sample_step = (n / 4096).max(1);
    let sample: Vec<&Vec<f32>> = vectors.iter().step_by(sample_step).collect();
    let mut centroids: Vec<Vec<f32>> = Vec::with_capacity(k);
    centroids.push(sample[0].clone());
    let mut max_sim = vec![-1.0f32; sample.len()];
    for s in 0..sample.len() {
        max_sim[s] = dot_f32(sample[s], &centroids[0]);
    }
    while centroids.len() < k {
        // Choose sample point with lowest similarity to nearest chosen centroid.
        let mut worst_idx = 0usize;
        let mut worst_sim = f32::INFINITY;
        for (idx, &sim) in max_sim.iter().enumerate() {
            if sim < worst_sim {
                worst_sim = sim;
                worst_idx = idx;
            }
        }
        let chosen = sample[worst_idx].clone();
        for (s, v) in sample.iter().enumerate() {
            let sim = dot_f32(v, &chosen);
            if sim > max_sim[s] {
                max_sim[s] = sim;
            }
        }
        centroids.push(chosen);
    }

    // Lloyd iterations over a deterministic sample when `n` is large, then one
    // full parallel assignment pass across all `n` vectors.
    let train_target = (k * 64).max(8_192).min(n);
    let train_step = (n / train_target).max(1);
    let train_vecs: Vec<&Vec<f32>> = if train_step > 1 {
        vectors.iter().step_by(train_step).collect()
    } else {
        vectors.iter().collect()
    };
    for _iter in 0..KMEANS_ITERS {
        let new_assign: Vec<usize> = train_vecs
            .par_iter()
            .map(|v| {
                let mut best_c = 0usize;
                let mut best_s = f32::NEG_INFINITY;
                for (ci, c) in centroids.iter().enumerate() {
                    let s = dot_f32(v, c);
                    if s > best_s {
                        best_s = s;
                        best_c = ci;
                    }
                }
                best_c
            })
            .collect();

        let mut sums = vec![vec![0.0f64; dims]; k];
        let mut counts = vec![0usize; k];
        for (i, &c) in new_assign.iter().enumerate() {
            counts[c] += 1;
            let acc = &mut sums[c];
            for (a, &x) in acc.iter_mut().zip(train_vecs[i]) {
                *a += x as f64;
            }
        }

        // Re-seed any empty cluster from the largest cluster's farthest vector.
        for ci in 0..k {
            if counts[ci] > 0 {
                let cvec: Vec<f32> = sums[ci].iter().map(|&x| x as f32).collect();
                if let Some(normed) = normalize_vector(cvec) {
                    centroids[ci] = normed;
                }
            } else if let Some((largest, _)) = counts.iter().enumerate().max_by_key(|&(_, &c)| c) {
                if let Some((far_idx, _)) = new_assign
                    .iter()
                    .enumerate()
                    .filter(|&(_, &c)| c == largest)
                    .min_by(|&(ia, _), &(ib, _)| {
                        dot_f32(train_vecs[ia], &centroids[largest])
                            .partial_cmp(&dot_f32(train_vecs[ib], &centroids[largest]))
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
                {
                    centroids[ci] = train_vecs[far_idx].clone();
                }
            }
        }
    }

    let assignments: Vec<usize> = vectors
        .par_iter()
        .map(|v| {
            let mut best_c = 0usize;
            let mut best_s = f32::NEG_INFINITY;
            for (ci, c) in centroids.iter().enumerate() {
                let s = dot_f32(v, c);
                if s > best_s {
                    best_s = s;
                    best_c = ci;
                }
            }
            best_c
        })
        .collect();

    (centroids, assignments)
}

pub fn index(rows: &[Value], c: &Config, out: &Path, m: &mut Value) -> Result<()> {
    for (n, f) in c.vectors.iter().enumerate() {
        let dims = f.dims;
        ensure!(
            !f.name.is_empty() && m["vectors"]["fields"].get(&f.name).is_none(),
            "missing or duplicate vector field name"
        );
        ensure!(
            (1..=65535).contains(&dims),
            "invalid vector dimensions: {dims}"
        );
        let encoding = match f.encoding.as_deref() {
            None | Some("int8") | Some("sq8") => VectorEncoding::Int8,
            Some("sq4") => VectorEncoding::Sq4,
            Some("sq6") => VectorEncoding::Sq6,
            Some(other) => bail!("unsupported vector encoding {other:?} (expected int8, sq6, or sq4)"),
        };
        let use_hadamard = f
            .hadamard
            .unwrap_or(matches!(encoding, VectorEncoding::Sq4 | VectorEncoding::Sq6) && dims.is_power_of_two());
        let hadamard_seed = if use_hadamard {
            DEFAULT_HADAMARD_SEED
        } else {
            0
        };
        let use_inline_refine =
            matches!(encoding, VectorEncoding::Sq4 | VectorEncoding::Sq6) && f.inline_refine.unwrap_or(false);

        // Parse & normalize vectors in parallel (no 64 MiB cap!).
        let mut raw_vectors: Vec<Vec<f32>> = rows
            .par_iter()
            .enumerate()
            .map(|(i, row)| {
                let value = path(row, &f.path, &f.name);
                let mut vec = vector_from_value(value, dims)
                    .and_then(normalize_vector)
                    .with_context(|| {
                        format!(
                            "invalid {} vector at document {} (expected {dims} finite dimensions and nonzero norm)",
                            f.name,
                            i + 1
                        )
                    })?;
                if hadamard_seed != 0 {
                    sign_flip_fwht(&mut vec, hadamard_seed);
                }
                Ok(vec)
            })
            .collect::<Result<_>>()?;

        // Compute variance-ordered permutation and apply in-place order matching `vector_lane.rs`.
        let permutation = variance_permutation(&raw_vectors, dims);
        let is_identity = permutation.iter().enumerate().all(|(i, &p)| p as usize == i);
        if !is_identity {
            raw_vectors.par_iter_mut().for_each(|v| {
                let mut permuted = vec![0.0f32; dims];
                apply_permutation(v, 0, &permutation, &mut permuted);
                *v = permuted;
            });
        }

        // Choose balanced IVF cluster count (`1` for small sites, ~195 vecs/cluster
        // via `1.6 * sqrt(N)` clamped `[4, 1024]`).
        let num_docs = raw_vectors.len();
        let k = f
            .clusters
            .unwrap_or_else(|| {
                if num_docs < 64 {
                    1
                } else {
                    ((num_docs as f64).sqrt() * 1.6).round() as usize
                }
            })
            .clamp(if num_docs < 64 { 1 } else { 4 }, 1024)
            .min(num_docs.max(1));

        let (centroids, assignments) = train_kmeans(&raw_vectors, dims, k);

        // Group document IDs per non-empty cluster.
        let mut members_by_cluster: Vec<Vec<u32>> = vec![Vec::new(); k];
        for (doc_id, &ci) in assignments.iter().enumerate() {
            members_by_cluster[ci].push(doc_id as u32);
        }
        let mut active_clusters: Vec<(Vec<f32>, Vec<u32>)> = centroids
            .into_iter()
            .zip(members_by_cluster)
            .filter(|(_, docs)| !docs.is_empty())
            .collect();
        if active_clusters.is_empty() {
            active_clusters.push((vec![0.0f32; dims], Vec::new()));
        }
        let cluster_count = active_clusters.len();

        // Quantize centroids: for residual SQ4/SQ6, use the unnormalized true cluster
        // mean (`raw_mean`) quantized to full `int8` so residual variance is minimized
        // and cross-subcluster scoring has near-zero centroid bias.
        let use_residual =
            matches!(encoding, VectorEncoding::Sq4 | VectorEncoding::Sq6) && cluster_count >= 1;
        let centroid_enc = if use_residual {
            VectorEncoding::Int8
        } else {
            encoding
        };
        let mut centroid_scales = Vec::with_capacity(cluster_count);
        let mut centroid_mins = Vec::with_capacity(
            if matches!(centroid_enc, VectorEncoding::Sq4 | VectorEncoding::Sq6) {
                cluster_count
            } else {
                0
            },
        );
        let mut centroid_codes =
            Vec::with_capacity(cluster_count * centroid_enc.code_bytes(dims));
        let mut dequantized_centroids: Vec<Vec<f32>> = if use_residual {
            Vec::with_capacity(cluster_count)
        } else {
            Vec::new()
        };
        for (centroid, docs) in &active_clusters {
            match centroid_enc {
                VectorEncoding::Int8 => {
                    let (scale, codes) = if use_residual && !docs.is_empty() {
                        let mut sum = vec![0.0f64; dims];
                        for &doc_id in docs {
                            let vec = &raw_vectors[doc_id as usize];
                            for d in 0..dims {
                                sum[d] += vec[d] as f64;
                            }
                        }
                        let inv = 1.0 / docs.len() as f64;
                        let raw_mean: Vec<f32> = sum.into_iter().map(|s| (s * inv) as f32).collect();
                        quantize_i8(&raw_mean)
                    } else {
                        quantize_i8(centroid)
                    };
                    if use_residual {
                        dequantized_centroids.push(
                            codes.iter().map(|&b| (b as i8 as f32) * scale).collect(),
                        );
                    }
                    centroid_scales.push(scale);
                    centroid_codes.extend_from_slice(&codes);
                }
                VectorEncoding::Sq4 => {
                    let (packed, scale, min) = pack_sq4(centroid);
                    centroid_scales.push(scale);
                    centroid_mins.push(min);
                    centroid_codes.extend_from_slice(&packed);
                }
                VectorEncoding::Sq6 => {
                    let (packed, scale, min) = pack_sq6_clipped(centroid, 3.0);
                    centroid_scales.push(scale);
                    centroid_mins.push(min);
                    centroid_codes.extend_from_slice(&packed);
                }
            }
        }

        // Encode & Zstd-compress cluster pages in parallel.
        // Only emit inline int8 refine when explicitly requested; int8 stores
        // full-precision codes and residual SQ4/SQ6+FWHT scores directly.
        let encoded_clusters: Vec<(usize, u64, Vec<u8>, usize)> = active_clusters
            .par_iter()
            .enumerate()
            .map(|(ci, (_, docs))| -> Result<(usize, u64, Vec<u8>, usize)> {
                let count = docs.len();
                let mut scales = Vec::with_capacity(count);
                let mut mins = Vec::with_capacity(
                    if matches!(encoding, VectorEncoding::Sq4 | VectorEncoding::Sq6) {
                        count
                    } else {
                        0
                    },
                );
                let mut codes = Vec::with_capacity(count * encoding.code_bytes(dims));
                let mut inline_refine = if use_inline_refine {
                    Vec::with_capacity(count * (4 + dims))
                } else {
                    Vec::new()
                };
                let mut residual_buf = if use_residual {
                    vec![0.0f32; dims]
                } else {
                    Vec::new()
                };
                for &doc_id in docs {
                    let vec = &raw_vectors[doc_id as usize];
                    match encoding {
                        VectorEncoding::Int8 => {
                            let (r_scale, r_codes) = quantize_i8(vec);
                            scales.push(r_scale);
                            codes.extend_from_slice(&r_codes);
                        }
                        VectorEncoding::Sq4 | VectorEncoding::Sq6 => {
                            if use_inline_refine {
                                let (r_scale, r_codes) = quantize_i8(vec);
                                inline_refine.extend_from_slice(&r_scale.to_le_bytes());
                                inline_refine.extend_from_slice(&r_codes);
                            }
                            let src = if use_residual {
                                let mu_hat = &dequantized_centroids[ci];
                                for d in 0..dims {
                                    residual_buf[d] = vec[d] - mu_hat[d];
                                }
                                residual_buf.as_slice()
                            } else {
                                vec.as_slice()
                            };
                            let (packed, s, mn) = if encoding == VectorEncoding::Sq6 {
                                pack_sq6_clipped(src, 3.0)
                            } else {
                                pack_sq4_clipped(src, 2.6)
                            };
                            scales.push(s);
                            mins.push(mn);
                            codes.extend_from_slice(&packed);
                        }
                    }
                }
                let raw_page = encode_vector_cluster_page_v2(
                    &f.name,
                    ci as u64,
                    encoding,
                    dims,
                    dims,
                    docs,
                    docs, // ordinals mirror doc IDs
                    &scales,
                    &mins,
                    &codes,
                    use_inline_refine.then_some(inline_refine.as_slice()),
                )
                .map_err(|e| anyhow::anyhow!("{e}"))?;
                let comp = zstd_compress(&raw_page)?;
                Ok((ci, count as u64, comp, raw_page.len()))
            })
            .collect::<Result<_>>()?;

        let prefix = format!("vectors/{n}");
        let pack_dir = format!("{prefix}/packs");
        let mut packs = Archive::new(out.join(&pack_dir), c.pack_bytes)?;
        let mut pending_clusters = Vec::with_capacity(cluster_count);
        for (_, count, comp, raw_len) in encoded_clusters {
            let ptr = packs.insert_compressed(comp, raw_len)?;
            pending_clusters.push((count, ptr));
        }
        let pack_table = packs.finish()?;

        let cluster_metas: Vec<VectorCluster> = pending_clusters
            .into_iter()
            .enumerate()
            .map(|(ci, (count, ptr))| VectorCluster {
                index: ci,
                count,
                physical_length: ptr.length as u64,
                pointer: Pointer {
                    pack: pack_table[ptr.file].clone().into(),
                    offset: ptr.at as u64,
                    length: ptr.length as u64,
                    logical_length: Some(ptr.raw as u64),
                    checksum: None,
                    checksum_row: None,
                }
                .with_xxh3(ptr.xxh3),
                has_inline_refine: use_inline_refine,
            })
            .collect();

        let refine = VectorRefine {
            row_bytes: (dims + 4) as u64,
            rows_per_pack: 0,
            packs: Vec::new(),
        };
        let root_raw = encode_vector_root_v2(&VectorRootV2Input {
            field: &f.name,
            metric: "cosine",
            encoding,
            hadamard_seed,
            coalesced_refine: use_inline_refine,
            residual_codes: use_residual,
            dims,
            coarse_dims: dims,
            total: num_docs as u64,
            permutation: &permutation,
            pack_table: &pack_table,
            centroid_scales: &centroid_scales,
            centroid_mins: &centroid_mins,
            centroid_codes: &centroid_codes,
            clusters: &cluster_metas,
            refine: &refine,
        })
        .map_err(|e| anyhow::anyhow!("{e}"))?;

        let compressed_root = zstd_compress(&root_raw)?;
        let root_hash = format!("{:016x}", xxh3_64(&compressed_root));
        let root_file = format!("{prefix}/root.{root_hash}.bin.zst");
        fs::create_dir_all(out.join(&prefix))?;
        fs::write(out.join(&root_file), compressed_root)?;

        m["vectors"]["fields"][&f.name] = json!({
            "name": f.name,
            "metric": "cosine",
            "dims": dims,
            "count": num_docs,
            "clusters": cluster_count,
            "encoding": match encoding {
                VectorEncoding::Int8 => "int8",
                VectorEncoding::Sq4 => "sq4",
                VectorEncoding::Sq6 => "sq6",
            },
            "coalescedRefine": use_inline_refine,
            "residualCodes": use_residual,
            "hadamard": hadamard_seed != 0,
            "format": VECTOR_ROOT_V2_FORMAT,
            "page_format": VECTOR_CLUSTER_PAGE_V2_FORMAT,
            "directory": { "file": root_file },
            "pack_dir": pack_dir
        });
    }
    Ok(())
}
