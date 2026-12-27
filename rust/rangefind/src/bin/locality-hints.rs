//! Convert GeoNames cities/postal TSV on stdin to optional locality hints.
use rangefind::osm::category_lexicon::fold;
use serde_json::json;
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, BufRead},
    path::PathBuf,
};

const MAX_CANDIDATES_PER_NAME: usize = 3;

fn record_candidate(
    places: &mut BTreeMap<String, Vec<(f64, f64, u64)>>,
    raw_name: &str,
    lat: f64,
    lon: f64,
    weight: u64,
) {
    let name = fold(raw_name);
    if name.encode_utf16().count() < 2
        || name.split_whitespace().count() > 4
        || name.bytes().any(|c| c.is_ascii_digit())
    {
        return;
    }
    let rlat = (lat * 1000.).round() / 1000.;
    let rlon = (lon * 1000.).round() / 1000.;
    let entries = places.entry(name).or_default();
    if let Some(existing) = entries
        .iter_mut()
        .find(|(y, x, _)| (*y - rlat).abs() <= 0.2 && (*x - rlon).abs() <= 0.2)
    {
        if weight > existing.2 {
            *existing = (rlat, rlon, weight);
        } else if weight == 1 && existing.2 == 1 {
            // Postal entries without population accumulate frequency.
            existing.2 += 1;
        }
        return;
    }
    entries.push((rlat, rlon, weight));
    entries.sort_by(|a, b| b.2.cmp(&a.2));
    if entries.len() > MAX_CANDIDATES_PER_NAME {
        entries.truncate(MAX_CANDIDATES_PER_NAME);
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = PathBuf::from(env::args_os().nth(1).ok_or("Missing output directory")?);
    let mut places: BTreeMap<String, Vec<(f64, f64, u64)>> = BTreeMap::new();
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields: Vec<_> = line.split('\t').collect();
        if fields.len() >= 15 {
            // GeoNames cities/allCountries TSV: name(1), asciiname(2), alternatenames(3), lat(4), lon(5), population(14).
            let (Ok(lat), Ok(lon)) = (fields[4].parse::<f64>(), fields[5].parse::<f64>()) else {
                continue;
            };
            if !(lat.abs() <= 90. && lon.abs() <= 180.) {
                continue;
            }
            let pop = fields[14].parse::<u64>().unwrap_or(1).max(1);
            record_candidate(&mut places, fields[1], lat, lon, pop);
            record_candidate(&mut places, fields[2], lat, lon, pop);
            if !fields[3].is_empty() {
                for alt in fields[3].split(',').take(16) {
                    record_candidate(&mut places, alt, lat, lon, pop);
                }
            }
        } else if fields.len() >= 11 {
            // GeoNames postal TSV: place_name(2), lat(9), lon(10).
            let (Ok(lat), Ok(lon)) = (fields[9].parse::<f64>(), fields[10].parse::<f64>()) else {
                continue;
            };
            if !(lat.abs() <= 90. && lon.abs() <= 180.) {
                continue;
            }
            record_candidate(&mut places, fields[2], lat, lon, 1);
        }
    }
    let mut pages = BTreeMap::new();
    for (name, mut entries) in places {
        if entries.is_empty() {
            continue;
        }
        entries.sort_by(|a, b| b.2.cmp(&a.2));
        entries.truncate(MAX_CANDIDATES_PER_NAME);
        let value = if entries.len() == 1 {
            json!([entries[0].0, entries[0].1])
        } else {
            json!(entries.iter().map(|(y, x, _)| [*y, *x]).collect::<Vec<_>>())
        };
        let hash = name.encode_utf16().fold(2166136261u32, |h, c| {
            (h ^ u32::from(c)).wrapping_mul(16777619)
        });
        pages
            .entry(hash >> 22)
            .or_insert_with(BTreeMap::new)
            .insert(name, value);
    }
    if pages.is_empty() {
        return Err("No usable locality coordinates".into());
    }
    fs::create_dir_all(&dir)?;
    for (id, page) in pages {
        fs::write(dir.join(format!("{id:x}.json")), serde_json::to_vec(&page)?)?;
    }
    Ok(())
}
