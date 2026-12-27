//! C ABI over [`crate::host::Session`]. The same symbols are exported by
//! the native `cdylib`/`staticlib` (iOS, Android NDK, desktop, Dart FFI)
//! and by the `wasm32-unknown-unknown` module, so every platform drives
//! the engine through one protocol.
//!
//! Strings cross as UTF-8 `(ptr, len)` pairs. Results come back through
//! `rf_poll`, which returns a pointer to a NUL-free UTF-8 JSON buffer whose
//! length is read with `rf_result_len`; the buffer stays valid until the
//! next `rf_poll` or `rf_sync` on that session. Memory for inputs is allocated by the
//! host with `rf_alloc` and released with `rf_free`.
//!
//! Protocol:
//! 1. `s = rf_session_new()`
//! 2. `op = rf_open(s, url, opts)` / `op = rf_call(s, engine, method, params)`
//! 3. loop: `rf_poll(s)` → `{requests, done, pending}`; perform each
//!    request and answer with `rf_complete` / `rf_complete_missing` /
//!    `rf_complete_error`; stop when your op appears in `done`.

#![allow(clippy::missing_safety_doc)]

use std::alloc::{alloc, dealloc, Layout};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use crate::host::Session;

const ALLOC_ALIGN: usize = 8;

struct Slot {
    session: Session,
    result: Vec<u8>,
    route: Option<crate::geo::route::PreparedRoute>,
    routes: HashMap<u32, crate::geo::route::PreparedRoute>,
    next_route: u32,
}

fn aligned_layout(len: usize) -> Option<Layout> {
    Layout::from_size_align(len.max(1), ALLOC_ALIGN).ok()
}

fn byte_layout(len: usize) -> Option<Layout> {
    Layout::from_size_align(len.max(1), 1).ok()
}

thread_local! {
    static SESSIONS: RefCell<HashMap<u32, Slot>> = RefCell::new(HashMap::new());
    static NEXT: Cell<u32> = const { Cell::new(0) };
}

unsafe fn input<'a>(ptr: *const u8, len: usize) -> &'a [u8] {
    if ptr.is_null() || len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(ptr, len)
    }
}

unsafe fn input_str(ptr: *const u8, len: usize) -> String {
    String::from_utf8_lossy(input(ptr, len)).into_owned()
}

unsafe fn input_json(ptr: *const u8, len: usize) -> serde_json::Value {
    let bytes = input(ptr, len);
    if bytes.is_empty() {
        return serde_json::Value::Null;
    }
    serde_json::from_slice(bytes).unwrap_or(serde_json::Value::Null)
}

/// Run `f` on session `id` with **no** `RefCell` borrow held: the slot is
/// taken out of the table for the call and put back afterwards. Engine code
/// runs inside `f`, and in wasm (`panic = "abort"`) a trap there unwinds
/// nothing; had the table stayed mutably borrowed, its borrow flag would
/// stay set and every later `rf_*` call on the instance would trap too.
/// Now a trap only loses the session it happened in.
fn with_session<T>(id: u32, fallback: T, f: impl FnOnce(&mut Slot) -> T) -> T {
    let Some(mut slot) = SESSIONS.with(|sessions| sessions.borrow_mut().remove(&id)) else { return fallback };
    let out = f(&mut slot);
    // The result buffer lives on the heap, so pointers into it stay valid
    // across the move back into the table.
    SESSIONS.with(|sessions| sessions.borrow_mut().insert(id, slot));
    out
}

/// Split `bytes` into the per-range buffers `lengths` describes using
/// unaligned reads so even external C callers cannot trigger alignment UB.
/// Returns `None` when the lengths do not sum to `bytes.len()` or overflow.
unsafe fn split_parts_raw(bytes: &[u8], lengths: *const u32, count: usize) -> Option<Vec<Vec<u8>>> {
    let mut out = Vec::with_capacity(count);
    let mut at = 0usize;
    for i in 0..count {
        let len = std::ptr::read_unaligned(lengths.add(i));
        let end = at.checked_add(usize::try_from(len).ok()?)?;
        out.push(bytes.get(at..end)?.to_vec());
        at = end;
    }
    (at == bytes.len()).then_some(out)
}

#[cfg(test)]
fn split_parts(bytes: &[u8], lengths: &[u32]) -> Option<Vec<Vec<u8>>> {
    unsafe { split_parts_raw(bytes, lengths.as_ptr(), lengths.len()) }
}

/// Allocate an 8-byte-aligned buffer safe for `u8`, `u32`, `u64`, and `f64`
/// FFI parameters. Must be released with `rf_free(ptr, len)` using the same
/// `len` passed here.
#[no_mangle]
pub extern "C" fn rf_alloc(len: usize) -> *mut u8 {
    let Some(layout) = aligned_layout(len) else { return std::ptr::null_mut() };
    unsafe { alloc(layout) }
}

#[no_mangle]
pub unsafe extern "C" fn rf_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        if let Some(layout) = aligned_layout(len) {
            dealloc(ptr, layout);
        }
    }
}

/// Allocate a 1-byte-aligned buffer matching `Vec<u8>`'s exact layout for
/// zero-copy ownership transfer into `rf_complete_single`. If not handed to
/// `rf_complete_single`, release it with `rf_free_bytes(ptr, len)`.
#[no_mangle]
pub extern "C" fn rf_alloc_bytes(len: usize) -> *mut u8 {
    let Some(layout) = byte_layout(len) else { return std::ptr::null_mut() };
    unsafe { alloc(layout) }
}

#[no_mangle]
pub unsafe extern "C" fn rf_free_bytes(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        if let Some(layout) = byte_layout(len) {
            dealloc(ptr, layout);
        }
    }
}

#[no_mangle]
pub extern "C" fn rf_session_new() -> u32 {
    let id = NEXT.with(|next| {
        let id = next.get().wrapping_add(1).max(1);
        next.set(id);
        id
    });
    SESSIONS.with(|sessions| {
        sessions.borrow_mut().insert(
            id,
            Slot { session: Session::new(), result: Vec::new(), route: None, routes: HashMap::new(), next_route: 0 },
        )
    });
    id
}

#[no_mangle]
pub extern "C" fn rf_session_free(session: u32) {
    // Dropped outside the table borrow: tearing a session down runs engine
    // code (cancelled loads reject and evict their cache entries).
    let slot = SESSIONS.with(|sessions| sessions.borrow_mut().remove(&session));
    drop(slot);
}

#[no_mangle]
pub unsafe extern "C" fn rf_open(session: u32, url: *const u8, url_len: usize, options: *const u8, options_len: usize) -> u32 {
    let url = input_str(url, url_len);
    let options = input_json(options, options_len);
    with_session(session, 0, |slot| slot.session.open(&url, options))
}

#[no_mangle]
pub unsafe extern "C" fn rf_call(
    session: u32,
    engine: u32,
    method: *const u8,
    method_len: usize,
    params: *const u8,
    params_len: usize,
) -> u32 {
    let method = input_str(method, method_len);
    let params = input_json(params, params_len);
    with_session(session, 0, |slot| slot.session.call(engine, &method, params))
}

#[no_mangle]
pub extern "C" fn rf_close(session: u32, engine: u32) -> u32 {
    with_session(session, 0, |slot| slot.session.close(engine) as u32)
}

/// Abort an in-flight operation cleanly. Returns `1` if the operation was
/// active and scheduled for cancellation, `0` otherwise.
#[no_mangle]
pub extern "C" fn rf_cancel(session: u32, op_id: u32) -> u32 {
    with_session(session, 0, |slot| slot.session.cancel(op_id) as u32)
}

/// Deliver bytes for request `request`. `data` holds the concatenated
/// per-range buffers; `lengths` (u32 × `count`) splits it and must sum to
/// exactly `data_len` — otherwise the request completes with an error
/// rather than with misaligned buffers. Pass `count = 0` for a whole-object
/// response.
#[no_mangle]
pub unsafe extern "C" fn rf_complete(
    session: u32,
    request: u32,
    data: *const u8,
    data_len: usize,
    lengths: *const u32,
    count: usize,
) {
    let bytes = input(data, data_len);
    let parts = if count == 0 {
        Some(vec![bytes.to_vec()])
    } else if lengths.is_null() {
        None
    } else {
        split_parts_raw(bytes, lengths, count)
    };
    with_session(session, (), |slot| match parts {
        Some(parts) => slot.session.complete(request, parts),
        None => slot.session.complete_error(
            request,
            &format!("Rangefind host returned inconsistent range lengths ({count} ranges over {data_len} bytes)."),
        ),
    });
}

/// Zero-copy single-buffer completion. Takes ownership of a buffer allocated
/// by `rf_alloc_bytes(data_len)` (exact `Vec<u8>` layout, align 1) and hands
/// it straight into `Bytes` without calling `to_vec()`. Always consumes
/// `(data, data_len)` even when `session` does not exist; pass `(null, 0)`
/// for an empty body.
#[no_mangle]
pub unsafe extern "C" fn rf_complete_single(session: u32, request: u32, data: *mut u8, data_len: usize) {
    let owned = if data.is_null() {
        Vec::new()
    } else {
        Vec::from_raw_parts(data, data_len, data_len.max(1))
    };
    with_session(session, (), |slot| slot.session.complete_single(request, owned));
}

#[no_mangle]
pub extern "C" fn rf_complete_missing(session: u32, request: u32) {
    with_session(session, (), |slot| slot.session.complete_missing(request));
}

#[no_mangle]
pub unsafe extern "C" fn rf_complete_error(session: u32, request: u32, message: *const u8, message_len: usize) {
    let message = input_str(message, message_len);
    with_session(session, (), |slot| slot.session.complete_error(request, &message));
}

/// Run a synchronous, I/O-free helper. The request is JSON
/// `{method, params}` and the result is `{ok, value}` or `{ok, error}`.
#[no_mangle]
pub unsafe extern "C" fn rf_sync(session: u32, request: *const u8, len: usize) -> *const u8 {
    use serde_json::json;
    let request = input_json(request, len);
    let method = request["method"].as_str().unwrap_or_default();
    let params = &request["params"];
    with_session(session, std::ptr::null(), |slot| {
        let outcome = match method.strip_prefix("geo.") {
            Some(name) => crate::geo::route::dispatch(&mut slot.route, name, params),
            #[cfg(feature = "osm")]
            None => crate::directory::dispatch(method, params),
            #[cfg(not(feature = "osm"))]
            None => Err(crate::error::Error::new("Rangefind: unknown synchronous method.")),
        };
        let response = match outcome {
            Ok(value) => {
                let mut result = json!({ "ok": true });
                result["value"] = value;
                result
            }
            Err(error) => json!({ "ok": false, "error": error.message() }),
        };
        slot.result = serde_json::to_vec(&response).unwrap_or_default();
        slot.result.as_ptr()
    })
}

/// Poll the session; returns a pointer to the JSON event buffer.
#[no_mangle]
pub extern "C" fn rf_poll(session: u32) -> *const u8 {
    poll_events(session, false)
}

/// The built-in web fetcher understands optional shared span coordinates.
/// Custom transports and older bindings retain the exact two-field ranges.
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn rf_poll_http(session: u32) -> *const u8 {
    poll_events(session, true)
}

fn poll_events(session: u32, http: bool) -> *const u8 {
    with_session(session, std::ptr::null(), |slot| {
        let mut value = slot.session.poll();
        if http {
            if let Some(requests) = value["requests"].as_array_mut() {
                crate::host::http::annotate(requests);
            }
        }
        slot.result = serde_json::to_vec(&value).unwrap_or_default();
        slot.result.as_ptr()
    })
}

/// Prepare a route and store it under a stable per-session handle so GPS
/// ticks never clobber one another or pay JSON overhead. Returns the handle
/// (> 0) on success or 0 on error; the JSON reply `{ok, handle, value}` or
/// `{ok, error}` is readable via `rf_result_len` (last result buffer pointer
/// returned by `rf_sync_last` / `rf_poll` is unnecessary — use `rf_result_ptr`).
#[no_mangle]
pub unsafe extern "C" fn rf_route_prepare(session: u32, request: *const u8, len: usize) -> u32 {
    use serde_json::json;
    let request = input_json(request, len);
    with_session(session, 0, |slot| {
        let mut scratch = None;
        match crate::geo::route::dispatch(&mut scratch, "prepareRoute", &request) {
            Ok(value) => {
                let Some(route) = scratch else {
                    slot.result = serde_json::to_vec(&json!({ "ok": false, "error": "Failed to prepare route." })).unwrap_or_default();
                    return 0;
                };
                slot.next_route = slot.next_route.wrapping_add(1).max(1);
                let handle = slot.next_route;
                slot.routes.insert(handle, route);
                slot.result = serde_json::to_vec(&json!({ "ok": true, "handle": handle, "value": value })).unwrap_or_default();
                handle
            }
            Err(error) => {
                slot.result = serde_json::to_vec(&json!({ "ok": false, "error": error.message() })).unwrap_or_default();
                0
            }
        }
    })
}

/// Release a route handle created by `rf_route_prepare`.
#[no_mangle]
pub extern "C" fn rf_route_close(session: u32, route_handle: u32) -> u32 {
    with_session(session, 0, |slot| slot.routes.remove(&route_handle).is_some() as u32)
}

/// Binary fast-path point-to-route matching bypassing JSON completely.
/// Writes 8 little-endian `f64` values to `out_ptr`:
/// `[distanceMeters, progressMeters, progressRatio, segmentIndex,
///   segmentProgress, bearingDegrees, rejoinLat, rejoinLon]`.
/// Returns: `1` = matched, `0` = no match, `-1` = invalid session/handle/ptr,
/// `-2` = invalid coordinates.
#[no_mangle]
pub unsafe extern "C" fn rf_match_point(
    session: u32,
    route_handle: u32,
    lat: f64,
    lon: f64,
    out_ptr: *mut f64,
) -> i32 {
    if out_ptr.is_null() {
        return -1;
    }
    with_session(session, -1, |slot| {
        let Some(route) = slot.routes.get(&route_handle) else { return -1 };
        match crate::geo::route::match_point_to_route(route, lat, lon) {
            Ok(Some(m)) => {
                let fields = [
                    m.distance_meters,
                    m.progress_meters,
                    m.progress_ratio,
                    m.segment_index as f64,
                    m.segment_progress,
                    m.bearing_degrees,
                    m.rejoin_point.lat,
                    m.rejoin_point.lon,
                ];
                for (i, val) in fields.into_iter().enumerate() {
                    std::ptr::write_unaligned(out_ptr.add(i), val);
                }
                1
            }
            Ok(None) => 0,
            Err(_) => -2,
        }
    })
}

/// Pointer to the session's current result buffer (valid until the next
/// `rf_poll`, `rf_sync`, `rf_route_prepare`, or `rf_places_open`).
#[no_mangle]
pub extern "C" fn rf_result_ptr(session: u32) -> *const u8 {
    with_session(session, std::ptr::null(), |slot| slot.result.as_ptr())
}

/// Open an OSM place index directly from raw UTF-8 JSON bytes without a
/// JavaScript parse/re-stringify round trip. Returns `1` on success, `0` on
/// error (UTF-8 error message placed in the session result buffer).
#[cfg(feature = "osm")]
#[no_mangle]
pub unsafe extern "C" fn rf_places_open(
    session: u32,
    handle: u32,
    index_ptr: *const u8,
    index_len: usize,
    aliases_ptr: *const u8,
    aliases_len: usize,
) -> u32 {
    use serde_json::{json, Value};
    with_session(session, 0, |slot| {
        let index: Value = match serde_json::from_slice(input(index_ptr, index_len)) {
            Ok(value) => value,
            Err(error) => {
                slot.result = format!("Invalid place index JSON: {error}").into_bytes();
                return 0;
            }
        };
        let aliases_bytes = input(aliases_ptr, aliases_len);
        let aliases: Value = if aliases_bytes.is_empty() {
            json!({})
        } else {
            match serde_json::from_slice(aliases_bytes) {
                Ok(value) => value,
                Err(error) => {
                    slot.result = format!("Invalid place aliases JSON: {error}").into_bytes();
                    return 0;
                }
            }
        };
        let params = json!({ "handle": handle, "index": index, "aliases": aliases });
        match crate::directory::dispatch("places.open", &params) {
            Ok(_) => {
                slot.result.clear();
                1
            }
            Err(error) => {
                slot.result = error.message().as_bytes().to_vec();
                0
            }
        }
    })
}

#[no_mangle]
pub extern "C" fn rf_result_len(session: u32) -> usize {
    with_session(session, 0, |slot| slot.result.len())
}

#[no_mangle]
pub extern "C" fn rf_version() -> u32 {
    // major << 16 | minor << 8 | patch
    let parse = |value: &str| value.parse::<u32>().unwrap_or(0);
    (parse(env!("CARGO_PKG_VERSION_MAJOR")) << 16) | (parse(env!("CARGO_PKG_VERSION_MINOR")) << 8) | parse(env!("CARGO_PKG_VERSION_PATCH"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_parts_requires_exact_lengths() {
        let data = b"abcdef";
        assert_eq!(split_parts(data, &[2, 4]), Some(vec![b"ab".to_vec(), b"cdef".to_vec()]));
        assert_eq!(split_parts(data, &[0, 6, 0]), Some(vec![vec![], data.to_vec(), vec![]]));
        assert_eq!(split_parts(data, &[2, 5]), None, "lengths past the data");
        assert_eq!(split_parts(data, &[2, 3]), None, "lengths short of the data");
        assert_eq!(split_parts(data, &[u32::MAX, u32::MAX, 2]), None, "lengths that overflow");
    }

    fn poll_json(session: u32) -> serde_json::Value {
        let ptr = rf_poll(session);
        let len = rf_result_len(session);
        serde_json::from_slice(unsafe { std::slice::from_raw_parts(ptr, len) }).unwrap()
    }

    #[test]
    fn synchronous_route_helpers_keep_only_their_own_session_state() {
        use serde_json::{json, Value};
        fn call(session: u32, method: &str, params: Value) -> Value {
            let request = serde_json::to_vec(&json!({ "method": method, "params": params })).unwrap();
            let result = unsafe { rf_sync(session, request.as_ptr(), request.len()) };
            serde_json::from_slice(unsafe { std::slice::from_raw_parts(result, rf_result_len(session)) }).unwrap()
        }
        let session = rf_session_new();
        let other = rf_session_new();
        let prepared = call(session, "geo.prepareRoute", json!({
            "route": [[179.9, 6], [-179.9, 6]], "options": {"corridorMeters": 1200}
        }));
        assert_eq!(prepared["ok"], true);
        assert_eq!(prepared["value"]["segments"][0]["start"]["lon"], 179.9);
        assert_eq!(prepared["value"]["corridorMeters"].as_f64(), Some(1200.0));
        let fix = json!({ "lat": 6, "lon": 180 });
        assert_eq!(call(other, "geo.matchPointToRoute", fix.clone())["ok"], false);
        assert_eq!(call(session, "geo.decodePolyline", json!({ "value": "!" }))["ok"], false);
        let hit = call(session, "geo.matchPointToRoute", fix);
        assert_eq!(hit["ok"], true);
        assert!((hit["value"]["progressRatio"].as_f64().unwrap() - 0.5).abs() < 1e-8);
        assert!(hit["value"]["distanceMeters"].as_f64().unwrap() < 1e-6);
        assert_eq!(poll_json(session)["requests"], json!([]));
        rf_session_free(other);
        rf_session_free(session);
    }

    #[test]
    fn inconsistent_lengths_complete_with_an_error() {
        let session = rf_session_new();
        let url = b"mem://idx/";
        let op = unsafe { rf_open(session, url.as_ptr(), url.len(), std::ptr::null(), 0) };
        let events = poll_json(session);
        let request = events["requests"][0]["id"].as_u64().unwrap() as u32;
        let data = b"{}";
        let lengths = [1u32, 5];
        unsafe { rf_complete(session, request, data.as_ptr(), data.len(), lengths.as_ptr(), lengths.len()) };
        let events = poll_json(session);
        let done = events["done"].as_array().unwrap().iter().find(|done| done["op"] == serde_json::json!(op)).cloned().unwrap();
        assert_eq!(done["ok"], serde_json::json!(false));
        assert!(done["error"].as_str().unwrap().contains("inconsistent range lengths"), "{done}");
        rf_session_free(session);
        assert!(rf_poll(session).is_null());
    }

    #[test]
    fn alloc_is_eight_byte_aligned_and_complete_single_works() {
        let ptr = rf_alloc(3);
        assert!(!ptr.is_null());
        assert_eq!(ptr as usize % 8, 0, "rf_alloc must return 8-byte aligned pointers");
        unsafe { rf_free(ptr, 3) };

        let bptr = rf_alloc_bytes(4);
        assert!(!bptr.is_null());
        unsafe {
            std::ptr::copy_nonoverlapping(b"test".as_ptr(), bptr, 4);
            let session = rf_session_new();
            let url = b"mem://idx/";
            let op = rf_open(session, url.as_ptr(), url.len(), std::ptr::null(), 0);
            let events = poll_json(session);
            let request = events["requests"][0]["id"].as_u64().unwrap() as u32;
            rf_complete_single(session, request, bptr, 4);
            let events = poll_json(session);
            let done = events["done"].as_array().unwrap().iter().find(|done| done["op"] == serde_json::json!(op)).unwrap();
            assert_eq!(done["ok"], serde_json::json!(false), "invalid manifest still settles cleanly");
            rf_session_free(session);
        }
    }

    #[test]
    fn cancel_aborts_inflight_operation() {
        let session = rf_session_new();
        let url = b"mem://idx/";
        let op = unsafe { rf_open(session, url.as_ptr(), url.len(), std::ptr::null(), 0) };
        assert_eq!(rf_cancel(session, op), 1);
        let events = poll_json(session);
        let done = events["done"].as_array().unwrap().iter().find(|d| d["op"] == serde_json::json!(op)).unwrap();
        assert_eq!(done["ok"], serde_json::json!(false));
        assert!(done["error"].as_str().unwrap().contains("cancelled"), "{done}");
        assert_eq!(rf_cancel(session, op), 0);
        rf_session_free(session);
    }

    #[test]
    fn route_handles_and_binary_match_point_isolate_routes() {
        use serde_json::json;
        let session = rf_session_new();
        let r1 = serde_json::to_vec(&json!({ "route": [[179.9, 6], [-179.9, 6]], "options": { "corridorMeters": 1200 } })).unwrap();
        let r2 = serde_json::to_vec(&json!({ "route": [[0, 0], [0, 1]], "options": { "corridorMeters": 1000 } })).unwrap();
        let h1 = unsafe { rf_route_prepare(session, r1.as_ptr(), r1.len()) };
        let h2 = unsafe { rf_route_prepare(session, r2.as_ptr(), r2.len()) };
        assert!(h1 > 0 && h2 > 0 && h1 != h2);

        let mut out = [0f64; 8];
        assert_eq!(unsafe { rf_match_point(session, h1, 6.0, 180.0, out.as_mut_ptr()) }, 1);
        assert!((out[2] - 0.5).abs() < 1e-8);
        assert!(out[0].abs() < 1e-6);
        assert_eq!(unsafe { rf_match_point(session, h2, 0.5, 0.0, out.as_mut_ptr()) }, 1);
        assert!((out[2] - 0.5).abs() < 1e-8);
        // h1 is still valid and unchanged after h2 was prepared and matched.
        assert_eq!(unsafe { rf_match_point(session, h1, 6.0, 180.0, out.as_mut_ptr()) }, 1);
        assert!((out[7].abs() - 180.0).abs() < 1e-6);
        assert_eq!(unsafe { rf_match_point(session, h1, 95.0, 0.0, out.as_mut_ptr()) }, -2);
        assert_eq!(rf_route_close(session, h1), 1);
        assert_eq!(unsafe { rf_match_point(session, h1, 6.0, 180.0, out.as_mut_ptr()) }, -1);
        assert_eq!(rf_route_close(session, h2), 1);
        rf_session_free(session);
    }
}
