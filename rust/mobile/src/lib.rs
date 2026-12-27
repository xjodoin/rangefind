//! Native mobile ABI v2. Shares one Tokio I/O runtime and split Search /
//! Routing / Mesh lanes across all sessions instead of spawning one 8 MiB
//! blocking thread per handle. Supports length-prefixed byte-buffer calls and
//! cooperative per-request cancellation.
#[cfg(target_os = "android")]
mod android;
mod device;
mod io;
mod navigation;
mod network;
mod places;
mod routing;
mod search;
#[cfg(test)]
mod tests;
mod threads;
mod traffic;
mod varint;

use io::{CancelToken, CANCELLED_ERR};
use navigation::MeshState;
use routing::{LiveState, MeshEdge, Routing, SegmentView};
use rustc_hash::FxHashMap;
use serde_json::{json, Value};
use std::{
    ffi::{c_char, CStr, CString},
    mem::ManuallyDrop,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Sender, SyncSender},
        Arc, Mutex, OnceLock,
    },
    thread,
};

/// Owned UTF-8 JSON byte buffer returned by `rfm_request_bytes`.
/// Free exactly once with `rfm_free_bytes`.
#[repr(C)]
pub struct RfmBytes {
    pub ptr: *mut u8,
    pub len: usize,
    pub cap: usize,
}

impl RfmBytes {
    fn from_vec(bytes: Vec<u8>) -> Self {
        let mut buf = ManuallyDrop::new(bytes);
        Self {
            ptr: buf.as_mut_ptr(),
            len: buf.len(),
            cap: buf.capacity(),
        }
    }
}

#[derive(Debug)]
struct Failure(Value);

impl Failure {
    fn cancelled() -> Self {
        Self(json!({"ok":false,"error":CANCELLED_ERR,"code":"RANGEFIND_CANCELLED"}))
    }
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        if message == CANCELLED_ERR {
            Self::cancelled()
        } else {
            Self(json!({"ok":false,"error":message}))
        }
    }
}

impl From<&str> for Failure {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

enum SearchCmd {
    Open {
        id: u64,
        params: Value,
        cancel: Option<CancelToken>,
        reply: SyncSender<Result<Value, Failure>>,
    },
    Call {
        id: u64,
        method: String,
        params: Value,
        cancel: Option<CancelToken>,
        reply: SyncSender<Result<Value, Failure>>,
    },
    DropSession(u64),
}

enum RoutingCmd {
    Open {
        id: u64,
        method: String,
        params: Value,
        reply: SyncSender<Result<RouteOpenReply, String>>,
    },
    Call {
        id: u64,
        method: String,
        params: Value,
        cancel: Option<CancelToken>,
        reply: SyncSender<Result<Value, String>>,
    },
    Route {
        id: u64,
        params: Value,
        live: FxHashMap<(u64, u64), LiveState>,
        cancel: Option<CancelToken>,
        reply: SyncSender<Result<(Value, Vec<MeshEdge>), String>>,
    },
    Locate {
        id: u64,
        leaf: u64,
        geom: u64,
        ratio_q12: u16,
        reply: SyncSender<Result<(f64, f64), String>>,
    },
    DropSession(u64),
}

struct RouteOpenReply {
    response: Value,
    epoch: String,
    available: bool,
    profile: String,
    region: Option<Value>,
    segment_view: SegmentView,
}

fn search_lane() -> &'static Sender<SearchCmd> {
    static LANE: OnceLock<Sender<SearchCmd>> = OnceLock::new();
    LANE.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<SearchCmd>();
        thread::Builder::new()
            .name("rfm-search".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                let mut sessions: FxHashMap<u64, search::Search> = FxHashMap::default();
                for cmd in rx {
                    match cmd {
                        SearchCmd::Open {
                            id,
                            params,
                            cancel,
                            reply,
                        } => {
                            let res = search::Search::open(params, cancel.as_ref()).map(
                                |(next, info)| {
                                    sessions.insert(id, next);
                                    info
                                },
                            );
                            let _ = reply.send(res);
                        }
                        SearchCmd::Call {
                            id,
                            method,
                            params,
                            cancel,
                            reply,
                        } => {
                            let res = match sessions.get_mut(&id) {
                                Some(s) => s.call(&method, params, cancel.as_ref()),
                                None => Err("Search index unavailable".into()),
                            };
                            let _ = reply.send(res);
                        }
                        SearchCmd::DropSession(id) => {
                            sessions.remove(&id);
                        }
                    }
                }
            })
            .expect("spawn search lane");
        tx
    })
}

fn routing_lane() -> &'static Sender<RoutingCmd> {
    static LANE: OnceLock<Sender<RoutingCmd>> = OnceLock::new();
    LANE.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<RoutingCmd>();
        thread::Builder::new()
            .name("rfm-routing".into())
            .stack_size(4 * 1024 * 1024)
            .spawn(move || {
                let mut sessions: FxHashMap<u64, Routing> = FxHashMap::default();
                for cmd in rx {
                    match cmd {
                        RoutingCmd::Open {
                            id,
                            method,
                            params,
                            reply,
                        } => {
                            let routing = sessions.entry(id).or_default();
                            let res = routing.call(&method, &params).map(|mut response| {
                                let available = response["routing"] == true;
                                let profile =
                                    response["profile"].as_str().unwrap_or("").to_owned();
                                let bounds = &response["routeBounds"];
                                let region = (|| {
                                    Some(json!({
                                        "lat": (bounds["minLat"].as_f64()? + bounds["maxLat"].as_f64()?) * 0.5,
                                        "lon": (bounds["minLon"].as_f64()? + bounds["maxLon"].as_f64()?) * 0.5
                                    }))
                                })();
                                if method == "init" {
                                    let info = &params["searchInfo"];
                                    response["total"] = json!(info["total"].as_u64().unwrap_or(0));
                                    response["attribution"] = json!(info["attribution"]
                                        .as_str()
                                        .unwrap_or("© OpenStreetMap contributors"));
                                    response["license"] = json!(info["license"]
                                        .as_str()
                                        .unwrap_or("ODbL-1.0"));
                                    response["searchUnavailable"] =
                                        info["searchUnavailable"].clone();
                                }
                                RouteOpenReply {
                                    response,
                                    epoch: routing.epoch(),
                                    available,
                                    profile,
                                    region,
                                    segment_view: routing.segment_view(),
                                }
                            });
                            let _ = reply.send(res);
                        }
                        RoutingCmd::Call {
                            id,
                            method,
                            params,
                            cancel,
                            reply,
                        } => {
                            let routing = sessions.entry(id).or_default();
                            let _ =
                                reply.send(routing.call_with_cancel(&method, &params, cancel.as_ref()));
                        }
                        RoutingCmd::Route {
                            id,
                            params,
                            live,
                            cancel,
                            reply,
                        } => {
                            let routing = sessions.entry(id).or_default();
                            let _ = reply.send(routing.route_with_live(
                                &params,
                                &live,
                                cancel.as_ref(),
                            ));
                        }
                        RoutingCmd::Locate {
                            id,
                            leaf,
                            geom,
                            ratio_q12,
                            reply,
                        } => {
                            let routing = sessions.entry(id).or_default();
                            let _ = reply.send(routing.locate(leaf, geom, ratio_q12));
                        }
                        RoutingCmd::DropSession(id) => {
                            sessions.remove(&id);
                        }
                    }
                }
            })
            .expect("spawn routing lane");
        tx
    })
}

struct SessionEntry {
    id: u64,
    region: Mutex<Option<Value>>,
    active: Mutex<FxHashMap<u64, CancelToken>>,
    mesh: Mutex<MeshState>,
}

struct RequestGuard {
    session: Arc<SessionEntry>,
    request_id: u64,
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if self.request_id != 0 {
            self.session
                .active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.request_id);
        }
    }
}

type Registry = Mutex<FxHashMap<u64, Arc<SessionEntry>>>;

fn handles() -> &'static Registry {
    static HANDLES: OnceLock<Registry> = OnceLock::new();
    HANDLES.get_or_init(Default::default)
}

fn next_request_id() -> u64 {
    static REQ_IDS: AtomicU64 = AtomicU64::new(1);
    REQ_IDS.fetch_add(1, Ordering::Relaxed)
}

fn new_session() -> u64 {
    static IDS: AtomicU64 = AtomicU64::new(1);
    let id = IDS.fetch_add(1, Ordering::Relaxed);
    let entry = Arc::new(SessionEntry {
        id,
        region: Mutex::new(None),
        active: Mutex::new(FxHashMap::default()),
        mesh: Mutex::new(MeshState::default()),
    });
    handles()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(id, entry);
    id
}

fn close(id: u64) {
    let removed = handles()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&id);
    if removed.is_some() {
        // Enqueue session teardown at the tail of lanes so already-queued
        // requests drain cleanly before state is released.
        let _ = search_lane().send(SearchCmd::DropSession(id));
        let _ = routing_lane().send(RoutingCmd::DropSession(id));
    }
}

fn cancel(id: u64, request_id: u64) {
    if request_id == 0 {
        return;
    }
    let session = handles()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&id)
        .cloned();
    if let Some(session) = session {
        let token = session
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&request_id)
            .cloned();
        if let Some(token) = token {
            token.cancel();
        }
    }
}

fn dispatch(
    session: &Arc<SessionEntry>,
    input: &[u8],
    cancel: Option<&CancelToken>,
) -> Result<Value, Failure> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        return Err(Failure::cancelled());
    }
    let mut body: Value = serde_json::from_slice(input).map_err(|e| e.to_string())?;
    if !body.is_object() {
        return Err("Expected request object".into());
    }
    let mut params = body["params"].take();
    if params.is_null() {
        params = json!({});
    }
    if !params.is_object() {
        return Err("Expected params object".into());
    }
    let method = body["method"].as_str().ok_or("Missing method")?;
    let id = session.id;
    match method {
        "open" => {
            let (tx, rx) = mpsc::sync_channel(1);
            search_lane()
                .send(SearchCmd::Open {
                    id,
                    params,
                    cancel: cancel.cloned(),
                    reply: tx,
                })
                .map_err(|_| "Worker stopped")?;
            rx.recv().map_err(|_| "Worker stopped")?
        }
        "init" | "useRouteBase" => {
            let bootstrap_arg = params["pulseMeshBootstrap"].as_str().map(str::to_owned);
            let (tx, rx) = mpsc::sync_channel(1);
            routing_lane()
                .send(RoutingCmd::Open {
                    id,
                    method: method.to_owned(),
                    params,
                    reply: tx,
                })
                .map_err(|_| "Worker stopped")?;
            let opened = rx
                .recv()
                .map_err(|_| "Worker stopped")?
                .map_err(Failure::from)?;
            *session.region.lock().unwrap_or_else(|e| e.into_inner()) = opened.region;
            session
                .mesh
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sync_route_open(
                    opened.epoch,
                    bootstrap_arg.as_deref(),
                    opened.available,
                    opened.profile,
                    opened.segment_view,
                );
            Ok(opened.response)
        }
        "regionFiles" | "snap" => {
            let (tx, rx) = mpsc::sync_channel(1);
            routing_lane()
                .send(RoutingCmd::Call {
                    id,
                    method: method.to_owned(),
                    params,
                    cancel: cancel.cloned(),
                    reply: tx,
                })
                .map_err(|_| "Worker stopped")?;
            rx.recv()
                .map_err(|_| "Worker stopped")?
                .map_err(Failure::from)
        }
        "route" => {
            let live = {
                let mut mesh = session.mesh.lock().unwrap_or_else(|e| e.into_inner());
                mesh.receive();
                mesh.live_states()
            };
            let (tx, rx) = mpsc::sync_channel(1);
            routing_lane()
                .send(RoutingCmd::Route {
                    id,
                    params,
                    live,
                    cancel: cancel.cloned(),
                    reply: tx,
                })
                .map_err(|_| "Worker stopped")?;
            let (result, mesh_edges) = rx
                .recv()
                .map_err(|_| "Worker stopped")?
                .map_err(Failure::from)?;
            {
                let mut mesh = session.mesh.lock().unwrap_or_else(|e| e.into_inner());
                mesh.follow_edges(mesh_edges);
                mesh.flush();
            }
            Ok(result)
        }
        "device" => session
            .mesh
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .call_device(params)
            .map_err(Failure::from),
        "pulseMesh" => dispatch_pulse(session, params, cancel).map_err(Failure::from),
        _ => {
            if matches!(method, "places.search" | "places.suggest") && params["anchor"].is_null() {
                if let Some(center) = session
                    .region
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                {
                    params["anchor"] = center;
                }
            }
            let (tx, rx) = mpsc::sync_channel(1);
            search_lane()
                .send(SearchCmd::Call {
                    id,
                    method: method.to_owned(),
                    params,
                    cancel: cancel.cloned(),
                    reply: tx,
                })
                .map_err(|_| "Worker stopped")?;
            rx.recv().map_err(|_| "Worker stopped")?
        }
    }
}

fn dispatch_pulse(
    session: &Arc<SessionEntry>,
    mut args: Value,
    cancel: Option<&CancelToken>,
) -> Result<Value, String> {
    let action = args["action"].as_str().unwrap_or("status").to_owned();
    let id = session.id;
    // Perform routing-lane calls BEFORE locking `session.mesh` to keep lanes decoupled.
    match action.as_str() {
        "location" => {
            let (tx, rx) = mpsc::sync_channel(1);
            let snap_res = if routing_lane()
                .send(RoutingCmd::Call {
                    id,
                    method: "snap".to_owned(),
                    params: args.clone(),
                    cancel: cancel.cloned(),
                    reply: tx,
                })
                .is_ok()
            {
                rx.recv().ok().and_then(Result::ok).unwrap_or_default()
            } else {
                Value::Null
            };
            args["snap"] = snap_res;
        }
        "followed" | "followedEta" => {
            let (followed_pos, live, profile) = {
                let mut mesh = session.mesh.lock().unwrap_or_else(|e| e.into_inner());
                mesh.receive();
                (
                    mesh.followed_position(),
                    if action == "followedEta" {
                        mesh.live_states()
                    } else {
                        FxHashMap::default()
                    },
                    mesh.profile.clone(),
                )
            };
            args["_position"] = Value::Null;
            args["_route"] = Value::Null;
            if let Some((leaf, geom, ratio_q12)) = followed_pos {
                let (tx, rx) = mpsc::sync_channel(1);
                if routing_lane()
                    .send(RoutingCmd::Locate {
                        id,
                        leaf,
                        geom,
                        ratio_q12,
                        reply: tx,
                    })
                    .is_ok()
                {
                    if let Ok(Ok((lat, lon))) = rx.recv() {
                        args["_position"] = json!({"lat": lat, "lon": lon});
                        if action == "followedEta" {
                            let req = json!({
                                "from": args["_position"],
                                "to": {"lat": args["lat"], "lon": args["lon"]},
                                "alternatives": 0
                            });
                            let (rtx, rrx) = mpsc::sync_channel(1);
                            if routing_lane()
                                .send(RoutingCmd::Route {
                                    id,
                                    params: req,
                                    live,
                                    cancel: cancel.cloned(),
                                    reply: rtx,
                                })
                                .is_ok()
                            {
                                if let Ok(Ok((route, _))) = rrx.recv() {
                                    args["_route"] = json!({
                                        "seconds": route["primary"]["seconds"],
                                        "profile": profile,
                                        "liveApplied": route["live"]["applied"]
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
        _ => {}
    }
    let mut mesh = session.mesh.lock().unwrap_or_else(|e| e.into_inner());
    if !matches!(action.as_str(), "followed" | "followedEta") {
        mesh.receive();
    }
    mesh.inject_ticket_if_missing(&mut args);
    let result = mesh.pulse(args);
    mesh.flush();
    result
}

fn request_bytes(id: u64, input: &[u8], request_id: u64) -> Vec<u8> {
    let result = (|| {
        let session = handles()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned()
            .ok_or("Session closed")?;
        let cancel_tok = if request_id != 0 {
            let tok = CancelToken::new();
            session
                .active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(request_id, tok.clone());
            Some(tok)
        } else {
            None
        };
        let _guard = RequestGuard {
            session: session.clone(),
            request_id,
        };
        dispatch(&session, input, cancel_tok.as_ref())
    })();
    let envelope = match result {
        Ok(value) => json!({"ok": true, "value": value}),
        Err(Failure(error)) => error,
    };
    serde_json::to_vec(&envelope)
        .unwrap_or_else(|_| br#"{"ok":false,"error":"Serialization failed"}"#.to_vec())
}

#[no_mangle]
pub extern "C" fn rfm_version() -> u32 {
    2
}

#[no_mangle]
pub extern "C" fn rfm_new() -> u64 {
    new_session()
}

#[no_mangle]
pub extern "C" fn rfm_next_request_id() -> u64 {
    next_request_id()
}

#[no_mangle]
pub extern "C" fn rfm_close(id: u64) {
    close(id)
}

#[no_mangle]
pub extern "C" fn rfm_cancel(id: u64, request_id: u64) {
    cancel(id, request_id)
}

/// # Safety
/// `input` must point to at least `input_len` readable bytes until the call returns.
#[no_mangle]
pub unsafe extern "C" fn rfm_request_bytes(
    id: u64,
    input: *const u8,
    input_len: usize,
    request_id: u64,
) -> RfmBytes {
    let bytes = if !input.is_null() && input_len > 0 {
        let slice = unsafe { std::slice::from_raw_parts(input, input_len) };
        request_bytes(id, slice, request_id)
    } else {
        br#"{"ok":false,"error":"Expected UTF-8 request"}"#.to_vec()
    };
    RfmBytes::from_vec(bytes)
}

/// # Safety
/// Pass an unfreed `RfmBytes` returned by `rfm_request_bytes` exactly once.
#[no_mangle]
pub unsafe extern "C" fn rfm_free_bytes(buf: RfmBytes) {
    if !buf.ptr.is_null() && buf.cap > 0 {
        drop(unsafe { Vec::from_raw_parts(buf.ptr, buf.len, buf.cap) });
    }
}

/// # Safety
/// Input must point to a valid NUL-terminated string until the call returns.
#[no_mangle]
pub unsafe extern "C" fn rfm_request(id: u64, input: *const c_char) -> *mut c_char {
    let result = if !input.is_null() {
        let bytes = unsafe { CStr::from_ptr(input) }.to_bytes();
        request_bytes(id, bytes, 0)
    } else {
        br#"{"ok":false,"error":"Expected UTF-8 request"}"#.to_vec()
    };
    CString::new(result)
        .expect("JSON contains no raw NUL")
        .into_raw()
}

/// # Safety
/// Pass null or an unfreed pointer returned by rfm_request.
#[no_mangle]
pub unsafe extern "C" fn rfm_free(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(unsafe { CString::from_raw(ptr) })
    }
}
