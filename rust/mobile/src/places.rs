//! Wayfind's compact place models, shared by all three bindings.
use serde_json::{json, Value};
fn string(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        _ => v.to_string(),
    }
}
fn join(items: &[String], delimiter: &str) -> String {
    items
        .iter()
        .filter(|v| !v.is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join(delimiter)
}
fn first(items: &[&Value], fallback: String) -> String {
    items
        .iter()
        .map(|v| string(v))
        .find(|v| !v.is_empty())
        .unwrap_or(fallback)
}
pub fn prepare(method: &str, p: &mut Value) -> Result<&'static str, String> {
    if p["anchor"]["lat"].is_number() && p["anchor"]["lon"].is_number() {
        p["near"] = p["anchor"].take();
    }
    match method {
        "places.search" => {
            if p["size"].as_u64().unwrap_or(0) == 0 {
                p["size"] = json!(20);
            }
            if !p["shards"].as_array().is_some_and(|s| !s.is_empty()) {
                p.as_object_mut().unwrap().remove("shards");
            }
            Ok("osm.search")
        }
        "places.suggest" => {
            p["size"] = json!(8);
            if p["inputOffset"].is_null() {
                p["inputOffset"] = json!(p["q"].as_str().unwrap_or("").encode_utf16().count());
            }
            Ok("osm.suggest")
        }
        "places.reverse" => {
            p["size"] = json!(1);
            Ok("osm.reverseGeocode")
        }
        _ => Err("Unknown places operation".into()),
    }
}
pub fn present(method: &str, response: Value) -> Value {
    if method == "places.suggest" {
        let suggestions:Vec<_>=response["suggestions"].as_array().into_iter().flatten().map(|s|json!({
            "text":string(&s["text"]),"mainText":first(&[&s["mainText"],&s["text"]],String::new()),
            "secondaryText":string(&s["secondaryText"]),"kind":string(&s["kind"]),
            "selectionQuery":first(&[&s["selection"]["query"],&s["text"]],String::new()),
            "selectionShards":s["selection"]["shards"].as_array().or_else(||s["shards"].as_array()).cloned().unwrap_or_default()
        })).collect();
        return json!({"suggestions":suggestions});
    }
    let places:Vec<_>=response["results"].as_array().into_iter().flatten().filter(|r|r["lat"].is_number()&&r["lon"].is_number()).map(|r|{
        let locality=join(&[string(&r["city"]),string(&r["state"]),string(&r["country"])],", ");
        let street=join(&[string(&r["house_number"]),string(&r["street"])]," ");
        json!({"id":string(&r["id"]),"name":first(&[&r["name"],&r["title"]],if street.is_empty(){"Unnamed place".into()}else{street.clone()}),
        "address":first(&[&r["address"]],join(&[street,locality.clone()],", ")),"locality":locality,
        "category":string(&r["category"]),"type":string(&r["type"]),"lat":r["lat"],"lon":r["lon"],"distanceMeters":r["distanceMeters"].as_f64()})
    }).collect();
    if method == "places.reverse" {
        json!({"place":places.first()})
    } else {
        json!({"places":places,"total":response["total"].as_u64().unwrap_or(0)})
    }
}
