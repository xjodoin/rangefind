//! Optional one-step prediction for map pans. Retain just one coarse anchor
//! and one shard ordinal in the engine. Never forward a coordinate or query
//! to the prefetch operation.
use super::core::{bbox_numbers_contain, viewport_anchor};
use super::host::Ctx;
use serde_json::Value;

#[derive(Clone, Copy)]
pub(super) struct Sample {
    lat: i32,
    lon: i32,
    warmed: Option<usize>,
}

fn valid(lat: f64, lon: f64) -> bool {
    (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lon)
}

fn anchor(params: &Value) -> Option<Sample> {
    let (lat, lon) = if let Some(near) = params.get("near").or_else(|| params["geo"].get("near")) {
        (near.get("lat")?.as_f64()?, near.get("lon")?.as_f64()?)
    } else {
        let viewport = &params["geo"]["box"];
        if !valid(viewport["minLat"].as_f64()?, viewport["minLon"].as_f64()?)
            || !valid(viewport["maxLat"].as_f64()?, viewport["maxLon"].as_f64()?)
        {
            return None;
        }
        let center = viewport_anchor(Some(viewport))?;
        (center.lat, center.lon)
    };
    valid(lat, lon).then(|| Sample {
        lat: (lat * 1000.0).round() as i32,
        lon: (lon * 1000.0).round() as i32,
        warmed: None,
    })
}

fn allowed(scope: &Value, shard: &Value, shards: &[Value]) -> bool {
    let matches = |name: &Value| {
        name.is_string()
            && (name == &shard["id"]
                || (shard["groups"]
                    .as_array()
                    .is_some_and(|groups| groups.contains(name))
                    && !shards.iter().any(|other| &other["id"] == name)))
    };
    match scope {
        Value::Null => true,
        Value::Array(names) => names.iter().any(matches),
        name => matches(name),
    }
}

/// Extrapolate one more pan of at most half a degree per axis. Prefer the
/// smallest newly entered coverage area if regional bounds overlap.
pub(super) fn warm(ctx: &Ctx<'_>, params: &Value) {
    let previous = ctx.caches.pan.take();
    if params["predictiveCache"] != true || !ctx.has("prefetchShards") {
        return;
    }
    let Some(shards) = ctx.manifest["shards"].as_array() else {
        return;
    };
    let Some(mut here) = anchor(params) else {
        return;
    };
    ctx.caches.pan.set(Some(here));
    let Some(last) = previous else { return };
    let wrap = |lon: i32| (lon + 180_000).rem_euclid(360_000) - 180_000;
    let dy = here.lat - last.lat;
    let dx = wrap(here.lon - last.lon);
    if dy.abs().max(dx.abs()) > 500 {
        return;
    }
    here.warmed = last.warmed;
    ctx.caches.pan.set(Some(here));
    if (dy, dx) == (0, 0) {
        return;
    }
    let lat = f64::from(here.lat + dy) / 1000.0;
    let lon = f64::from(wrap(here.lon + dx)) / 1000.0;
    if !valid(lat, lon) {
        return;
    }
    let best = shards
        .iter()
        .enumerate()
        .filter_map(|(ordinal, shard)| {
            let id = shard.get("id")?.as_str().filter(|id| !id.is_empty())?;
            let [s, w, n, e] = shard.get("bbox")?.as_array()?.as_slice() else {
                return None;
            };
            let bbox = [s.as_f64()?, w.as_f64()?, n.as_f64()?, e.as_f64()?];
            let [south, west, north, east] = bbox;
            if !valid(south, west)
                || !valid(north, east)
                || south > north
                || !bbox_numbers_contain(bbox, lat, lon)
                || bbox_numbers_contain(
                    bbox,
                    f64::from(here.lat) / 1000.,
                    f64::from(here.lon) / 1000.,
                )
                || !allowed(&params["shards"], shard, shards)
            {
                return None;
            }
            let width = if east < west {
                east + 360. - west
            } else {
                east - west
            };
            Some((ordinal, id, (north - south) * width))
        })
        .min_by(|a, b| a.2.total_cmp(&b.2));
    if let Some((ordinal, id, _)) = best {
        if last.warmed != Some(ordinal) {
            here.warmed = Some(ordinal);
            ctx.caches.pan.set(Some(here));
            ctx.prefetch_shards(&[id.to_owned()], false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::host::{LocalFuture, OsmCaches, OsmEngine};
    use super::*;
    use crate::error::Result;
    use serde_json::json;
    use std::{cell::RefCell, rc::Rc};

    #[derive(Default)]
    struct Recorder {
        calls: RefCell<Vec<Value>>,
        cache: Rc<OsmCaches>,
    }
    impl OsmEngine for Recorder {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({"shards":[
                {"id":"west","bbox":[0.,-1.,1.,0.]},
                {"id":"outer","bbox":[0.,0.,2.,2.]},
                {"id":"east","bbox":[0.,0.,1.,1.],"groups":["test"]},
                {"id":"date","bbox":[0.,-180.,1.,-179.]},
                {"id":"bad","bbox":[0,null,1,1]}
            ]}))
        }
        fn has(&self, name: &str) -> bool {
            name == "prefetchShards"
        }
        fn caches(&self) -> Rc<OsmCaches> {
            self.cache.clone()
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            assert_eq!(method, "prefetchShards");
            self.calls.borrow_mut().push(params);
            Box::pin(async { Ok(Value::Null) })
        }
    }
    fn point(lon: f64) -> Value {
        json!({"predictiveCache":true, "near":{"lat":0.5,"lon":lon}})
    }

    #[test]
    fn warm_once_without_sending_coordinates_or_text() {
        let engine = Recorder::default();
        let ctx = Ctx::new(&engine);
        for lon in [-0.35, -0.30, -0.12, -0.12, -0.05, 0.02, 0.30] {
            let mut query = point(lon);
            query["q"] = json!("private");
            warm(&ctx, &query);
        }
        assert_eq!(&*engine.calls.borrow(), &[json!({"names":["east"]})]);
    }

    #[test]
    fn avoid_unrequested_or_invalid_predictions() {
        let engine = Recorder::default();
        let ctx = Ctx::new(&engine);
        for bad in [
            json!({"near":{"lat":0.5,"lon":-0.2}}),
            json!({"predictiveCache":false}),
            json!({"predictiveCache":true,"near":{"lon":0.5,"lat":null}}),
            point(181.),
            point(-1.),
            json!({"predictiveCache":true,"geo":{"box":{"minLat":2,"maxLat":1,"minLon":0,"maxLon":0}}}),
        ] {
            warm(&ctx, &point(-0.2));
            warm(&ctx, &bad);
            warm(&ctx, &point(-0.07));
        }
        assert!(engine.calls.borrow().is_empty());
        assert!(std::mem::size_of::<Sample>() <= 32);
    }

    #[test]
    fn respect_explicit_shards_groups_and_engine_boundaries() {
        for (scope, expected) in [
            (json!([]), 0),
            (json!(["west"]), 0),
            (json!("test"), 1),
            (json!(["east"]), 1),
        ] {
            let first = Recorder::default();
            let second = Recorder::default();
            let mut query = point(-0.1);
            query["shards"] = scope;
            warm(&Ctx::new(&first), &point(-0.3));
            warm(&Ctx::new(&second), &query);
            assert!(second.calls.borrow().is_empty());
            warm(&Ctx::new(&first), &query);
            assert_eq!(first.calls.borrow().len(), expected);
        }
    }

    #[test]
    fn viewport_projects_over_dateline() {
        let engine = Recorder::default();
        let ctx = Ctx::new(&engine);
        warm(&ctx, &point(179.7));
        warm(
            &ctx,
            &json!({"predictiveCache":true,"geo":{"box":{
                "minLat":0.45,"maxLat":0.55,"minLon":179.7,"maxLon":-179.9
            }}}),
        );
        assert_eq!(&*engine.calls.borrow(), &[json!({"names":["date"]})]);
    }
}
