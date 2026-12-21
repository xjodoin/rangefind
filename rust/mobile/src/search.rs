use crate::{io::Source, places, Failure};
use rangefind::host::Session;
use serde_json::{json, Value};
mod reads;

pub struct Search {
    session: Session,
    source: Source,
    hints: Option<Source>,
    engine: u32,
    shards: Vec<Value>,
}
impl Search {
    pub fn open(mut options: Value) -> Result<(Self, Value), Failure> {
        let mut source = Source::new(options["baseUrl"].as_str().ok_or("Missing baseUrl")?)?;
        if let Some(cache_dir) = options["cacheDir"].as_str().filter(|dir| !dir.is_empty()) {
            let budget = options["diskCacheBudgetBytes"]
                .as_u64()
                .unwrap_or(crate::io::DEFAULT_DISK_CACHE_BUDGET_BYTES);
            source = source.with_disk_cache(cache_dir, budget);
        }
        if source.base.as_str() == "https://osm.rangefind.dev/"
            && options.get("localityHintsUrl").is_none()
        {
            options["localityHintsUrl"] = json!("https://rangefind.dev/map/locality-hints/");
        }
        let hints = options["localityHintsUrl"]
            .as_str()
            .filter(|url| !url.is_empty())
            .map(Source::new)
            .transpose()?;
        if let Some(hints) = &hints {
            options["localityHintsUrl"] = json!(hints.base.as_str())
        }
        let mut session = Session::new();
        options["includeManifest"] = json!(true);
        if options["cacheBudgetBytes"].is_null() {
            options["cacheBudgetBytes"] = json!(32 * 1024 * 1024);
        }
        let op = session.open(source.base.as_str(), options);
        let mut search = Self {
            session,
            source,
            hints,
            engine: 0,
            shards: vec![],
        };
        let result = search.finish(op)?;
        search.engine = result["engine"].as_u64().ok_or("Invalid engine")? as u32;
        search.shards = result["manifest"]["shards"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let meta = &result["manifest"]["meta"];
        let is_osm = result["summary"]["kind"].as_str() != Some("polygons");
        let default_attr = if is_osm { "© OpenStreetMap contributors" } else { "" };
        let default_lic = if is_osm { "ODbL-1.0" } else { "" };
        let info = json!({"total":result["summary"]["total"].as_u64().unwrap_or(0),
            "attribution":meta["attribution"].as_str().unwrap_or(default_attr),
            "license":meta["license"].as_str().unwrap_or(default_lic),"summary":result["summary"]});
        Ok((search, info))
    }
    pub fn call(&mut self, method: &str, mut params: Value) -> Result<Value, Failure> {
        let places = method.starts_with("places.");
        let operation = if places {
            places::prepare(method, &mut params)?
        } else {
            method
        };
        // A device without a fix must not turn each keystroke into a
        // planet-wide read of hundreds of regional indexes.
        if places
            && self.shards.len() > 16
            && operation != "osm.reverseGeocode"
            && params["near"].is_null()
            && params["shards"].is_null()
        {
            if let Some(point) = self.locality(&params) {
                params["near"] = point;
            } else if method == "places.suggest" {
                return Ok(json!({"suggestions":[]}));
            } else {
                return Err("Select a search region or provide a location for this query".into());
            }
        }
        let op = self.session.call(self.engine, operation, params.clone());
        let value = match self.finish(op) {
            // A stale overlapping region can be missing a facet file. Retry
            // covering shards independently before failing the whole lookup.
            Err(e)
                if e.0["minimumVersion"].is_null()
                    && method == "places.reverse"
                    && params["shards"].is_null() =>
            {
                let mut found = None;
                for id in self.coverage(&params) {
                    params["shards"] = json!([id]);
                    let op = self.session.call(self.engine, operation, params.clone());
                    match self.finish(op) {
                        Ok(page) if page["results"][0].is_object() => {
                            found = Some(page);
                            break;
                        }
                        Err(err) if !err.0["minimumVersion"].is_null() => return Err(err),
                        _ => {}
                    }
                }
                found.ok_or(e)?
            }
            other => other?,
        };
        Ok(if places {
            places::present(method, value)
        } else {
            value
        })
    }
    fn locality(&self, params: &Value) -> Option<Value> {
        let name = rangefind::osm::category_lexicon::fold(params["q"].as_str()?);
        if name.encode_utf16().count() < 4 {
            return None;
        }
        let hash = name.encode_utf16().fold(2166136261u32, |h, c| {
            (h ^ u32::from(c)).wrapping_mul(16777619)
        });
        let bytes = self
            .hints
            .as_ref()?
            .read(&format!("{:x}.json", hash >> 22), None)
            .ok()?;
        let page: Value = serde_json::from_slice(&bytes).ok()?;
        let pair = page.get(name)?;
        Some(json!({"lat":pair[0].as_f64()?,"lon":pair[1].as_f64()?}))
    }
    fn coverage(&self, params: &Value) -> Vec<String> {
        let mut ids: Vec<_> = self
            .shards
            .iter()
            .filter_map(|s| {
                let lat = params["lat"].as_f64()?;
                let lon = params["lon"].as_f64()?;
                let b = &s["bbox"];
                let (a, c, d, e) = (
                    b[0].as_f64()?,
                    b[1].as_f64()?,
                    b[2].as_f64()?,
                    b[3].as_f64()?,
                );
                if (a..=d).contains(&lat) && (c..=e).contains(&lon) {
                    Some(((d - a) * (e - c), s["id"].as_str()?.to_owned()))
                } else {
                    None
                }
            })
            .collect();
        ids.sort_by(|a, b| a.0.total_cmp(&b.0));
        ids.into_iter().take(8).map(|(_, id)| id).collect()
    }
    fn finish(&mut self, op: u32) -> Result<Value, Failure> {
        loop {
            let mut poll = self.session.poll();
            let requests = poll["requests"].as_array().ok_or("Invalid poll")?;
            let mut pending = requests.as_slice();
            while !pending.is_empty() {
                let (batch, rest) = pending.split_at(reads::window(pending));
                pending = rest;
                let source = &self.source;
                let hints = self.hints.as_ref();
                let responses = reads::batch(batch, |url, range| {
                    hints
                        .filter(|h| url.starts_with(h.base.as_str()))
                        .unwrap_or(source)
                        .read(url, range)
                });
                for (request, response) in batch.iter().zip(responses) {
                    let id = request["id"].as_u64().unwrap_or(0) as u32;
                    match response {
                        Ok(parts) => self.session.complete(id, parts),
                        Err(e) if e == "missing" => self.session.complete_missing(id),
                        Err(e) => self.session.complete_error(id, &e),
                    }
                }
            }
            let no_reads = requests.is_empty();
            if let Some(done) = poll["done"]
                .as_array_mut()
                .and_then(|ops| ops.iter_mut().find(|v| v["op"] == op))
            {
                return if done["ok"] == true {
                    Ok(done["value"].take())
                } else {
                    let mut failure =
                        Failure::from(done["error"].as_str().unwrap_or("Query failed"));
                    for key in ["code", "minimumVersion"] {
                        if done[key].is_string() {
                            failure.0[key] = done[key].take();
                        }
                    }
                    Err(failure)
                };
            }
            if no_reads {
                return Err("Engine stalled".into());
            }
        }
    }
}
