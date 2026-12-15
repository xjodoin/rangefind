//! Portable Canadian place and healthcare directory indexes (version 1).
use crate::{bail, Error, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use unicode_normalization::UnicodeNormalization;
use unicode_properties::{GeneralCategoryGroup as Group, UnicodeGeneralCategory};

fn normalize(s: &str, ascii: bool) -> String {
    let decomposed: String = if ascii {
        s.nfkd().collect()
    } else {
        s.nfd().collect()
    };
    let mut text = String::new();
    let mut separator = false;
    for c in decomposed
        .chars()
        .filter(|c| c.general_category_group() != Group::Mark)
        .flat_map(char::to_lowercase)
    {
        if (!ascii || c.is_ascii())
            && matches!(c.general_category_group(), Group::Letter | Group::Number)
        {
            if separator && !text.is_empty() {
                text.push(' ');
            }
            text.push(c);
            separator = false;
        } else {
            separator = true;
        }
    }
    text
}
fn coordinates(row: &Value) -> Result<(f64, f64)> {
    if let (Some(lat), Some(lon)) = (row["lat"].as_f64(), row["lon"].as_f64()) {
        if lat.abs() <= 90. && lon.abs() <= 180. {
            return Ok((lat, lon));
        }
    }
    bail!("Invalid coordinates")
}
fn rows(index: &Value) -> Result<&[Value]> {
    if index["version"] != 1 {
        bail!("Unsupported directory version");
    }
    index["rows"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| Error::new("Missing directory rows"))
}
fn limit(n: &Value, default: usize) -> Result<usize> {
    if n.is_null() {
        return Ok(default);
    }
    n.as_u64()
        .filter(|x| *x <= 9007199254740991)
        .map(|x| x.min(usize::MAX as u64) as usize)
        .ok_or_else(|| Error::new("Invalid result limit"))
}

pub fn build_resource_index(kind: &str, resources: &[Value]) -> Result<Value> {
    if kind.trim().is_empty() {
        bail!("Missing resource type");
    }
    let mut postings = serde_json::Map::new();
    let mut ids = HashSet::new();
    let mut records = Vec::with_capacity(resources.len());
    for (i, r) in resources.iter().enumerate() {
        let id = r["id"].as_str().unwrap_or_default();
        let name = r["name"].as_str().unwrap_or_default();
        if id.trim().is_empty()
            || name.trim().is_empty()
            || !ids.insert(id)
            || !r["details"].is_object()
        {
            bail!("Invalid resource");
        }
        coordinates(r)?;
        let key = normalize(name, true);
        let mut parts = vec![key.as_str()];
        if let Some(aliases) = r.get("aliases") {
            for a in aliases
                .as_array()
                .ok_or_else(|| Error::new("Invalid aliases"))?
            {
                parts.push(a.as_str().ok_or_else(|| Error::new("Invalid alias"))?);
            }
        }
        parts.push(r["details"]["address"].as_str().unwrap_or_default());
        let words = normalize(&parts.join(" "), true);
        for prefix in words.split_whitespace().filter_map(|w| w.get(..3)) {
            let list = postings
                .entry(prefix)
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .unwrap();
            if list.last().and_then(Value::as_u64) != Some(i as u64) {
                list.push(json!(i));
            }
        }
        records.push(json!({"id":id,"name":name,"lat":r["lat"],"lon":r["lon"],"details":r["details"],"key":key,"words":format!(" {words}")}));
    }
    Ok(json!({"version":1,"type":kind,"rows":records,"postings":postings}))
}
pub fn search_resource_index(index: &Value, input: &str, options: &Value) -> Result<Value> {
    let records = rows(index)?;
    let postings = index["postings"]
        .as_object()
        .ok_or_else(|| Error::new("Missing resource postings"))?;
    let size = limit(&options["limit"], 10)?;
    let origin = if options["lat"].is_null() && options["lon"].is_null() {
        None
    } else {
        Some(coordinates(options)?)
    };
    let key = normalize(input, true);
    if size == 0 || key.len() < 3 {
        return Ok(json!([]));
    }
    let mut shortest: Option<&Vec<Value>> = None;
    let mut terms = Vec::new();
    for word in key.split_whitespace() {
        terms.push(format!(" {word}"));
        if let Some(prefix) = word.get(..3) {
            let Some(list) = postings.get(prefix).and_then(Value::as_array) else {
                return Ok(json!([]));
            };
            if shortest.is_none_or(|old| list.len() < old.len()) {
                shortest = Some(list);
            }
        }
    }
    let mut hits = vec![];
    for i in 0..shortest.map_or(records.len(), Vec::len) {
        let record = match shortest {
            None => &records[i],
            Some(list) => list[i]
                .as_u64()
                .and_then(|x| usize::try_from(x).ok())
                .and_then(|n| records.get(n))
                .ok_or_else(|| Error::new("Invalid resource posting"))?,
        };
        let words = record["words"].as_str().unwrap_or_default();
        if !terms.iter().all(|term| words.contains(term)) {
            continue;
        }
        let distance = if let Some((lat, lon)) = origin {
            let (y, x) = coordinates(record)?;
            (y - lat).hypot((x - lon) * lat.to_radians().cos())
        } else {
            0.
        };
        let name = record["key"].as_str().unwrap_or_default();
        let rank = if name == key {
            0.
        } else if name.starts_with(&key) {
            120.
        } else {
            240.
        };
        let penalty = if record["details"]["address"]
            .as_str()
            .unwrap_or_default()
            .is_empty()
        {
            250.
        } else {
            0.
        };
        hits.push((distance * 111000. + rank + penalty, distance, record));
    }
    hits.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));
    Ok(Value::Array(
        hits.into_iter().take(size).map(|x| x.2.clone()).collect(),
    ))
}

#[derive(Default)]
pub struct PlaceIndex {
    regions: HashMap<String, String>,
    localities: HashMap<String, Vec<String>>,
    places: Vec<Value>,
}
impl PlaceIndex {
    pub fn new(index: &Value, aliases: &Value) -> Result<Self> {
        let mut out = Self::default();
        for r in rows(index)? {
            let name = r[1]
                .as_str()
                .ok_or_else(|| Error::new("Missing place name"))?;
            let shard = r[2].as_str().ok_or_else(|| Error::new("Missing shard"))?;
            let key = normalize(name, false);
            out.regions.insert(normalize(shard, false), shard.into());
            if r[5] != "hospital" {
                let group = out.localities.entry(key.clone()).or_default();
                if !group.iter().any(|s| s == shard) {
                    group.push(shard.to_owned());
                }
            }
            out.places.push(json!({"id":r[0],"name":name,"shard":shard,"lat":r[3],"lon":r[4],"type":r[5],"population":r[6],"city":r[7],"key":key}));
        }
        if let Some(map) = aliases.as_object() {
            for (alias, shard) in map {
                if let Some(s) = shard.as_str() {
                    out.regions.insert(normalize(alias, false), s.into());
                }
            }
        }
        Ok(out)
    }
    pub fn lookup(&self, input: &str, size: usize) -> Value {
        let mut parts: Vec<_> = input
            .split(',')
            .map(|s| normalize(s, false))
            .filter(|s| !s.is_empty())
            .collect();
        if parts.is_empty() {
            return json!({"results":[],"shards":[]});
        }
        let term = parts.remove(0);
        let region = parts.last().and_then(|s| self.regions.get(s));
        if region.is_some() {
            parts.pop();
        }
        let city = parts.last();
        let shards = region
            .map(std::slice::from_ref)
            .or_else(|| city.and_then(|s| self.localities.get(s).map(Vec::as_slice)))
            .unwrap_or_default();
        let mut matches = vec![];
        if !term.as_bytes()[0].is_ascii_digit() && parts.len() <= 1 {
            let (medical, words): (Vec<_>, Vec<_>) = term
                .split_whitespace()
                .partition(|s| matches!(*s, "hospital" | "hopital" | "chu"));
            for p in &self.places {
                let key = p["key"].as_str().unwrap_or_default();
                let rank = if key == term {
                    0
                } else if key.starts_with(&term) {
                    1
                } else if !medical.is_empty()
                    && !words.is_empty()
                    && words.iter().all(|s| key.contains(s))
                {
                    2
                } else {
                    continue;
                };
                if (!shards.is_empty() && !shards.iter().any(|s| p["shard"] == s.as_str()))
                    || (!medical.is_empty() && p["type"] != "hospital")
                    || city.is_some_and(|s| {
                        normalize(p["city"].as_str().unwrap_or_default(), false) != *s
                    })
                {
                    continue;
                }
                matches.push((rank, p["population"].as_f64().unwrap_or_default(), p));
            }
        }
        matches.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.total_cmp(&a.1)));
        json!({"results":matches.into_iter().take(size).map(|x|x.2).collect::<Vec<_>>(),"shards":shards})
    }
}

#[cfg(target_arch = "wasm32")]
thread_local! {
    static PLACES: std::cell::RefCell<HashMap<u32, PlaceIndex>> = Default::default();
}
pub fn dispatch(method: &str, p: &Value) -> Result<Value> {
    let input = p["input"].as_str().unwrap_or_default();
    match method {
        "maps.toMigrationPlace" => Ok(crate::osm::google_maps_adapter::to_migration_place(
            &p["result"],
        )),
        "resource.normalize" => Ok(json!(normalize(input, true))),
        "resource.build" => build_resource_index(
            p["type"].as_str().unwrap_or_default(),
            p["resources"]
                .as_array()
                .ok_or_else(|| Error::new("Missing resources"))?,
        ),
        "resource.search" => search_resource_index(&p["index"], input, &p["options"]),
        #[cfg(target_arch = "wasm32")]
        "places.open" | "places.lookup" | "places.close" => PLACES.with(|cell| {
            let mut places = cell.borrow_mut();
            let id = p["handle"]
                .as_u64()
                .and_then(|x| u32::try_from(x).ok())
                .ok_or_else(|| Error::new("Invalid handle"))?;
            match method {
                "places.open" => {
                    places.insert(id, PlaceIndex::new(&p["index"], &p["aliases"])?);
                    Ok(Value::Null)
                }
                "places.close" => {
                    places.remove(&id);
                    Ok(Value::Null)
                }
                _ => Ok(places
                    .get(&id)
                    .ok_or_else(|| Error::new("Closed directory"))?
                    .lookup(input, limit(&p["size"], 5)?)),
            }
        }),
        _ => bail!("Unknown directory method {method}"),
    }
}
