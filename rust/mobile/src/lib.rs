//! Native mobile ABI. Each handle owns a worker since the Rangefind engine
//! uses Rc internally and callers may resume on different OS threads.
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
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    ffi::{c_char, CStr, CString},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, SyncSender},
        Mutex, OnceLock,
    },
    thread,
};

// Keep the shared host's error fields across the worker thread and FFI.
#[derive(Debug)]
struct Failure(Value);

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self(json!({"ok":false,"error":message}))
    }
}

impl From<&str> for Failure {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

#[derive(Default)]
struct Client {
    search: Option<search::Search>,
    navigation: navigation::Navigation,
}
impl Client {
    fn run(&mut self, input: &str) -> Result<Value, Failure> {
        let mut body: Value = serde_json::from_str(input).map_err(|e| e.to_string())?;
        if !body.is_object() {
            return Err("Expected request object".into());
        }
        let mut params = body["params"].take();
        if params.is_null() {
            params = json!({})
        }
        if !params.is_object() {
            return Err("Expected params object".into());
        }
        let method = body["method"].as_str().ok_or("Missing method")?;
        match method {
            "open" => {
                let (next, info) = search::Search::open(params)?;
                self.search = Some(next);
                Ok(info)
            }
            "init" | "useRouteBase" | "regionFiles" | "route" | "snap" | "device" | "pulseMesh" => {
                self.navigation.call(method, params).map_err(Failure::from)
            }
            _ => {
                if matches!(method, "places.search" | "places.suggest")
                    && params["anchor"].is_null()
                {
                    if let Some(center) = self.navigation.region() {
                        params["anchor"] = center.clone();
                    }
                }
                self.search
                    .as_mut()
                    .ok_or("Search index unavailable")?
                    .call(method, params)
            }
        }
    }
}
type Job = (String, SyncSender<Result<Value, Failure>>);
type Registry = Mutex<HashMap<u64, SyncSender<Job>>>;
fn handles() -> &'static Registry {
    static HANDLES: OnceLock<Registry> = OnceLock::new();
    HANDLES.get_or_init(Default::default)
}
fn new_session() -> u64 {
    static IDS: AtomicU64 = AtomicU64::new(1);
    let id = IDS.fetch_add(1, Ordering::Relaxed);
    let (tx, rx) = mpsc::sync_channel::<Job>(32);
    let worker = thread::Builder::new()
        .name("rangefind".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let mut client = Client::default();
            for (input, reply) in rx {
                let _ = reply.send(client.run(&input));
            }
        });
    if worker.is_err() {
        return 0;
    }
    handles()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(id, tx);
    id
}
fn close(id: u64) {
    handles()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&id);
}
fn request(id: u64, input: &str) -> String {
    let result = (|| {
        let tx = handles()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned()
            .ok_or("Session closed")?;
        let (reply, rx) = mpsc::sync_channel(1);
        tx.send((input.to_owned(), reply))
            .map_err(|_| "Session closed")?;
        rx.recv().map_err(|_| "Worker stopped")?
    })();
    match result {
        Ok(value) => json!({"ok":true,"value":value}),
        Err(Failure(error)) => error,
    }
    .to_string()
}
#[no_mangle]
pub extern "C" fn rfm_version() -> u32 {
    1
}
#[no_mangle]
pub extern "C" fn rfm_new() -> u64 {
    new_session()
}
#[no_mangle]
pub extern "C" fn rfm_close(id: u64) {
    close(id)
}
/// # Safety
/// Input must point to a valid NUL-terminated string until the call returns.
#[no_mangle]
pub unsafe extern "C" fn rfm_request(id: u64, input: *const c_char) -> *mut c_char {
    let result = if !input.is_null() {
        unsafe { CStr::from_ptr(input) }
            .to_str()
            .ok()
            .map(|s| request(id, s))
    } else {
        None
    }
    .unwrap_or_else(|| json!({"ok":false,"error":"Expected UTF-8 request"}).to_string());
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
