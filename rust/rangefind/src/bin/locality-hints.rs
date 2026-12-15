//! Convert GeoNames postal TSV on stdin to optional locality hints for older roots.
use rangefind::osm::category_lexicon::fold;
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, BufRead},
    path::PathBuf,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = PathBuf::from(env::args_os().nth(1).ok_or("Missing output directory")?);
    let mut places = BTreeMap::new();
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields: Vec<_> = line.split('\t').collect();
        if fields.len() < 11 {
            continue;
        }
        let name = fold(fields[2]);
        if name.encode_utf16().count() < 4
            || name.split_whitespace().count() > 4
            || name.bytes().any(|c| c.is_ascii_digit())
        {
            continue;
        }
        let (Ok(lat), Ok(lon)) = (fields[9].parse::<f64>(), fields[10].parse::<f64>()) else {
            continue;
        };
        if !(lat.abs() <= 90. && lon.abs() <= 180.) {
            continue;
        }
        let previous = places.entry(name).or_insert_with(|| {
            Some([(lat * 1000.).round() / 1000., (lon * 1000.).round() / 1000.])
        });
        if previous.is_some_and(|[y, x]| (y - lat).abs() > 0.2 || (x - lon).abs() > 0.2) {
            *previous = None;
        }
    }
    let mut pages = BTreeMap::new();
    for (name, point) in places {
        if let Some(point) = point {
            let hash = name.encode_utf16().fold(2166136261u32, |h, c| {
                (h ^ u32::from(c)).wrapping_mul(16777619)
            });
            pages
                .entry(hash >> 22)
                .or_insert_with(BTreeMap::new)
                .insert(name, point);
        }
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
