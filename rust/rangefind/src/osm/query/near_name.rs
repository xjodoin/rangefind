//! Resolve a name shared by a nearby venue and a distant locality.
//! Global name routing can retain only the population winner, even when
//! the regional name dictionary has complete pointers to local namesakes.
use serde_json::{json, Value};

use super::core::{
    anchor_coverage_shards, explicit_shard_scope, haversine_meters, is_locality_type,
    locality_exact_response, LatLon, NEARBY_CATEGORY_RADII_METERS, NEAR_TEXT_RADIUS_METERS,
};
use super::deps::{fold, fold_value};
use super::host::{Ctx, Locality};
use super::js::{field, nullish};
use super::locality::exact_authority_scope;

const VENUE_RADIUS: f64 = NEARBY_CATEGORY_RADII_METERS[0];

/// Only use a complete, small group of exact names. A top hit from a chain
/// or an address prefix cannot establish a unique nearby destination.
pub(super) async fn verified_destination(
    ctx: &Ctx<'_>,
    page: &Value,
    q: &str,
    coverage: &[String],
    anchor: LatLon,
) -> Option<Value> {
    let key = fold(q);
    let mut names = page["suggestions"]
        .as_array()?
        .iter()
        .filter(|s| s["full"] != false && fold_value(s.get("text")) == key);
    let name = names.next()?;
    let shard = name["docShard"].as_str()?;
    if names.next().is_some() || !coverage.iter().any(|id| id == shard) || !ctx.has("hydrateRows") {
        return None;
    }
    let mut ids = Vec::new();
    for doc in name
        .get("doc")
        .into_iter()
        .chain(name["docs"].as_array().into_iter().flatten())
    {
        let id = doc.as_u64()?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    // Merged dictionaries may only retain the strongest region's ordinals.
    // In that case only a population-backed locality is safe to promote.
    let count = name["count"].as_f64()?;
    let partial = count != ids.len() as f64;
    if partial {
        if name["weight"].as_f64()? <= count || name["doc"].as_u64().is_none() {
            return None;
        }
        ids.truncate(1);
    }
    if ids.is_empty() || ids.len() > 3 {
        return None;
    }
    let rows: Vec<_> = ids.iter().map(|id| json!([id, 0])).collect();
    let mut context = json!({"shard":shard, "hasTextTerms":false, "preferDocPages":false});
    if !name["generation"].is_null() {
        context["generation"] = name["generation"].clone();
    }
    let docs = ctx
        .engine
        .call("hydrateRows", json!({"context":context, "rows":rows}))
        .await
        .ok()?;
    let docs = docs.as_array()?;
    if docs.len() != ids.len() {
        return None;
    }
    let mut winner = None;
    for (hit, id) in docs.iter().zip(ids) {
        if hit["index"] != id
            || hit["shard"] != shard
            || hit["generation"] != name["generation"]
            || fold_value(hit.get("name")) != key
        {
            return None;
        }
        let distance = haversine_meters(
            anchor.lat,
            anchor.lon,
            hit["lat"].as_f64()?,
            hit["lon"].as_f64()?,
        );
        if is_locality_type(hit.get("type")) && distance <= NEAR_TEXT_RADIUS_METERS {
            // A nearby city with the same primary name takes precedence.
            if hit["category"] != "place"
                || name["doc"] != id
                || (partial && hit["population"].as_f64() != name["weight"].as_f64())
            {
                return None;
            }
            let mut item = name.clone();
            item["result"] = hit.clone();
            return Some(item);
        }
        if !partial
            && distance <= VENUE_RADIUS
            && matches!(
                hit["category"].as_str(),
                Some("amenity" | "tourism" | "leisure" | "shop" | "office" | "craft")
            )
        {
            if winner.is_some() {
                return None;
            }
            let mut item = name.clone();
            item["doc"] = json!(id);
            item["result"] = hit.clone();
            item["result"]["distanceMeters"] = json!(distance);
            winner = Some(item);
        }
    }
    winner
}

pub(super) async fn search(
    ctx: &Ctx<'_>,
    params: &Value,
    q: &str,
    anchor: LatLon,
) -> Option<Value> {
    let mut coverage = anchor_coverage_shards(ctx, anchor);
    if nullish(field(params, "shards")) {
        // Overlapping bounding boxes are common along borders. Keep the
        // optional regional lookup bounded even in dense coverage.
        if coverage.is_empty() || coverage.len() > 3 {
            return None;
        }
        let global = exact_authority_scope(ctx, q).await?;
        if global.count <= 1.0 || (global.shards.len() == 1 && coverage.contains(&global.shards[0]))
        {
            return None;
        }
    } else {
        let scope = explicit_shard_scope(params);
        if scope.len() != 1 || !coverage.contains(&scope[0]) {
            return None;
        }
        coverage = scope;
    }
    let page = ctx
        .suggest(json!({"q":q, "size":32, "shards":coverage}))
        .await
        .ok()?;
    let destination = verified_destination(ctx, &page, q, &coverage, anchor).await?;
    let hit = &destination["result"];
    if is_locality_type(hit.get("type")) {
        let place = Locality {
            doc: hit.as_object()?.clone(),
            search_stats: None,
        };
        return Some(locality_exact_response(&place, params, q));
    }
    Some(json!({
        "total":1, "page":1, "size":params["size"], "approximate":true,
        "results":[hit], "resolvedQuery":hit["name"],
        "stats":{"plannerLane":"osmNearExactText", "osmIntentLocalNameProof":true,
                 "osmIntentCoverageShards":coverage, "osmIntentRadiusMeters":VENUE_RADIUS}
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Result;
    use crate::osm::query::{
        search_osm_query_with, suggest_osm_query_with, LocalFuture, OsmCaches, OsmEngine,
    };
    use crate::rt::Runtime;
    use std::rc::Rc;

    struct Names {
        venue: Value,
        other: Value,
    }

    impl Names {
        fn example() -> Self {
            Self {
                venue: json!({"name":"Olympia","type":"theatre","category":"amenity","shard":"qc",
                    "index":2,"generation":1,"lat":45.517,"lon":-73.557}),
                other: json!({"name":"Olympia","shard":"qc","index":1,"generation":1,"lat":45.9,"lon":-74.12}),
            }
        }
    }

    impl OsmEngine for Names {
        fn manifest(&self) -> Rc<Value> {
            Rc::new(json!({"features":{"shards":true},"suggest_routing":{},
                "shards":[{"id":"qc","bbox":[45,-75,47,-72]}, {"id":"wa","bbox":[46,-124,49,-120]}]}))
        }
        fn caches(&self) -> Rc<OsmCaches> {
            Rc::new(OsmCaches::new())
        }
        fn has(&self, name: &str) -> bool {
            matches!(name, "authorityLookup" | "suggest" | "hydrateRows")
        }
        fn call<'a>(&'a self, method: &'a str, params: Value) -> LocalFuture<'a, Result<Value>> {
            Box::pin(async move {
                Ok(match method {
                    "authorityLookup" => {
                        json!({"matches":[{"text":"Olympia","full":true,"weight":55000,
                        "count":394,"doc":3,"docShard":"wa","shards":["wa"]},
                        {"text":"OLYMPIA","full":true,"weight":3,"count":8,"doc":4,"docShard":"other","shards":["other"]}]})
                    }
                    "suggest" => {
                        assert_eq!(params["shards"], json!(["qc"]));
                        json!({"suggestions":[
                            {"text":"Boulevard Olympia","weight":64,"docShard":"qc","doc":42},
                            {"text":"Olympia","weight":2,"count":2,"doc":1,"docs":[1,2],
                             "generation":1,"docShard":"qc","shards":["qc"]}
                        ]})
                    }
                    "hydrateRows" if params["context"]["shard"] == "wa" => json!([{
                        "name":"Olympia","category":"place","type":"city","population":55000,"index":3,"shard":"wa","lat":47.05,"lon":-122.9
                    }]),
                    "hydrateRows" => {
                        assert_eq!(params["context"]["generation"], 1);
                        if params["rows"] == json!([[1, 0]]) {
                            return Ok(json!([self.other]));
                        }
                        assert_eq!(params["rows"], json!([[1, 0], [2, 0]]));
                        json!([self.other, self.venue])
                    }
                    _ => panic!("unexpected {method}: {params}"),
                })
            })
        }
    }

    #[test]
    fn exact_venue_beats_remote_city_and_street_suggestions() {
        Runtime::new()
            .block_on(async move {
                let engine = Names::example();
                let mut params = json!({"q":"olympia","near":{"lat":45.53,"lon":-73.62},"size":1});
                let response = search_osm_query_with(&engine, &params).await?;
                assert_eq!(response["results"][0]["type"], "theatre");
                assert!(response["results"][0]["distanceMeters"].as_f64().unwrap() < 6000.);
                let page = suggest_osm_query_with(&engine, &params).await?;
                let first = &page["suggestions"][0];
                assert_eq!(first["result"]["type"], "theatre");
                assert_eq!(first["doc"], 2);
                params["shards"] = first["selection"]["shards"].clone();
                assert_eq!(
                    search_osm_query_with(&engine, &params).await?["results"][0]["type"],
                    "theatre"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn prefer_nearby_locality_to_distant_population_winner() {
        Runtime::new().block_on(async move {
            let mut engine = Names::example();
            engine.other = json!({"index":1,"generation":1,"name":"Olympia","type":"town","category":"place","shard":"qc","lat":45.54,"lon":-73.62});
            let params=json!({"q":"olympia","near":{"lat":45.53,"lon":-73.62}});
            let result=search_osm_query_with(&engine,&params).await?;
            assert_eq!(result["results"][0]["type"], "town");
            Ok(())
        }).unwrap();
    }

    #[test]
    fn partial_border_group_can_only_prove_a_local_population_winner() {
        Runtime::new().block_on(async move {
            let mut engine=Names::example();
            engine.other=json!({"index":1,"generation":1,"name":"Olympia","type":"town","category":"place",
                "shard":"qc","lat":45.54,"lon":-73.62,"population":12345});
            let ctx=Ctx::new(&engine);
            let scope=vec!["neighbor".to_string(),"qc".to_string()];
            let anchor=LatLon {lat:45.53,lon:-73.62};
            let mut page=json!({"suggestions":[{"text":"Olympia","count":3,"weight":12345,"docShard":"qc",
                "generation":1,"doc":1,"docs":[1,2]}]});
            let item = verified_destination(&ctx,&page,"olympia",&scope,anchor).await.unwrap();
            assert_eq!(item["result"]["type"], "town");
            page["suggestions"][0]["weight"]=json!(12346);
            assert!(verified_destination(&ctx,&page,"olympia",&scope,anchor).await.is_none());
            Ok(())
        }).unwrap();
    }

    #[test]
    fn keep_city_without_a_unique_verified_nearby_venue() {
        Runtime::new()
            .block_on(async move {
                let params = json!({"q":"olympia","near":{"lat":45.53,"lon":-73.62}});
                for change in [
                    json!({"generation":0}),
                    json!({"name":"Olympia Annex"}),
                    json!({"category":"highway"}),
                    json!({"lat":45.9}),
                    json!({"shard":"other"}),
                    json!({"index":42}),
                ] {
                    let mut engine = Names::example();
                    engine
                        .venue
                        .as_object_mut()
                        .unwrap()
                        .extend(change.as_object().unwrap().clone());
                    assert_eq!(
                        search_osm_query_with(&engine, &params).await?["results"][0]["type"],
                        "city"
                    );
                }
                let mut engine = Names::example();
                engine.other = engine.venue.clone();
                engine.other["index"] = json!(1);
                assert_eq!(
                    search_osm_query_with(&engine, &params).await?["results"][0]["type"],
                    "city"
                );
                assert_eq!(
                    search_osm_query_with(&Names::example(), &json!({"q":"olympia"})).await?
                        ["results"][0]["type"],
                    "city"
                );
                Ok(())
            })
            .unwrap();
    }
}
