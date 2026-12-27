//! Host session: the engine driven by an external event loop.
//!
//! WebAssembly modules, Swift, Kotlin, Dart and C hosts all talk to the
//! engine the same way: they start operations (open an index, run a query),
//! then repeatedly `poll` for (a) fetch requests the engine needs performed
//! and (b) finished operations. The host performs fetches with whatever the
//! platform offers (`fetch`, URLSession, OkHttp, asset readers) and hands
//! the bytes back with `complete`. No threads, no callbacks across the
//! boundary, no async runtime on the host side — just data in and out.
//!
//! The C ABI in `ffi.rs` is a thin byte-buffer wrapper over this type.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use serde_json::{json, Value};

use crate::engine::{Engine, EngineOptions};
use crate::error::{Error, Result};
use crate::rt::{Promise, Runtime, CANCELLED_MESSAGE};
use crate::transport::{FetchResponse, HostTransport, Transport};
use crate::util::bytes::Bytes;

pub mod http;

#[derive(Default)]
struct CancelState {
    cancelled: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl CancelState {
    fn cancel(&self) {
        self.cancelled.set(true);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }
}

struct Cancellable<F> {
    state: Rc<CancelState>,
    future: F,
}

impl<F: Future<Output = Result<Value>>> Future for Cancellable<F> {
    type Output = Result<Value>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: we never move `future` out of `self` (only project a pinned ref).
        let this = unsafe { self.get_unchecked_mut() };
        if this.state.cancelled.get() {
            return Poll::Ready(Err(Error::new(CANCELLED_MESSAGE)));
        }
        let mut slot = this.state.waker.borrow_mut();
        if !slot.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            *slot = Some(cx.waker().clone());
        }
        drop(slot);
        unsafe { Pin::new_unchecked(&mut this.future) }.poll(cx)
    }
}

pub struct Session {
    runtime: Runtime,
    transport: Rc<HostTransport>,
    engines: Rc<RefCell<HashMap<u32, Engine>>>,
    next_engine: Rc<RefCell<u32>>,
    next_op: u32,
    ops: Vec<(u32, Promise<Value>, Rc<CancelState>)>,
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

impl Session {
    pub fn new() -> Self {
        Session {
            runtime: Runtime::new(),
            transport: Rc::new(HostTransport::new()),
            engines: Rc::new(RefCell::new(HashMap::new())),
            next_engine: Rc::new(RefCell::new(0)),
            next_op: 0,
            ops: Vec::new(),
        }
    }

    fn start(&mut self, future: impl Future<Output = Result<Value>> + 'static) -> u32 {
        self.next_op = self.next_op.wrapping_add(1).max(1);
        let op = self.next_op;
        let cancel = Rc::new(CancelState::default());
        let wrapped = Cancellable { state: cancel.clone(), future };
        let promise = self.runtime.start(wrapped);
        self.ops.push((op, promise, cancel));
        self.runtime.run_until_stalled();
        op
    }

    /// Cancel an in-flight operation. Its future is dropped on the next pump
    /// (immediately via `run_until_stalled`), releasing any reserved cache slots
    /// and stopping further fetches. Returns `true` if `op` was active.
    pub fn cancel(&mut self, op: u32) -> bool {
        let Some((_, _, cancel)) = self.ops.iter().find(|(id, _, _)| *id == op) else {
            return false;
        };
        cancel.cancel();
        self.runtime.run_until_stalled();
        true
    }

    /// Open an index. Return its summary, optionally including the root manifest.
    pub fn open(&mut self, base_url: &str, options: Value) -> u32 {
        let transport: Rc<dyn Transport> = self.transport.clone();
        let base = base_url.to_string();
        let engines = self.engines.clone();
        let next = self.next_engine.clone();
        let runtime = self.runtime.clone();
        self.start(async move {
            let include_manifest = options["includeManifest"] == true;
            #[cfg(feature = "osm")]
            let hints = options["localityHintsUrl"].as_str().filter(|url| !url.is_empty()).map(|url| {
                crate::osm::query::LocalityHints { url: url.to_owned(), transport: transport.clone() }
            });
            let engine = Engine::open_with_runtime(transport, &base, EngineOptions::from_json(options), runtime).await?;
            #[cfg(feature = "osm")]
            if let Some(hints) = hints {
                let manifest = engine.manifest();
                if manifest["shards"].is_array() && manifest["suggest_routing"].is_null() {
                    engine.set_extension("osm.localityHints", Rc::new(hints));
                }
            }
            let id = {
                let mut counter = next.borrow_mut();
                *counter += 1;
                *counter
            };
            let mut result = json!({ "engine": id, "summary": engine.summary() });
            if include_manifest {
                result["manifest"] = engine.manifest();
            }
            engines.borrow_mut().insert(id, engine);
            Ok(result)
        })
    }

    /// Run `method` (`search`, `count`, `suggest`, `vectorSearch`,
    /// `authorityLookup`, `loadFacetValues`, ...) on an open engine.
    pub fn call(&mut self, engine: u32, method: &str, params: Value) -> u32 {
        let found = self.engines.borrow().get(&engine).cloned();
        let method = method.to_string();
        self.start(async move {
            match found {
                Some(engine) if method == "osm.search" && params["trace"] == true => {
                    let before = engine.transfer_stats();
                    let mut response = engine.call(&method, params).await?;
                    let after = engine.transfer_stats();
                    let mut total = 0;
                    let mut spans = Vec::new();
                    if let Some(buckets) = after.as_object() {
                        for (name, bucket) in buckets {
                            let diff = |key: &str| bucket[key].as_u64().unwrap_or(0).saturating_sub(before[name][key].as_u64().unwrap_or(0));
                            let count = diff("requests");
                            let bytes = diff("bytes");
                            if count > 0 {
                                total += bytes;
                                spans.push(json!({ "name": format!("{name}.fetch"), "count": count, "bytes": bytes }));
                            }
                        }
                    }
                    // This is an engine-wide transfer interval. Concurrent
                    // operations on this engine may share reads.
                    response["stats"]["trace"] = json!({ "spans": spans, "totalBytes": total, "scope": "engine" });
                    Ok(response)
                }
                Some(engine) => engine.call(&method, params).await,
                None => Err(Error::new(format!("Rangefind engine {engine} is not open."))),
            }
        })
    }

    pub fn close(&mut self, engine: u32) -> bool {
        self.engines.borrow_mut().remove(&engine).is_some()
    }

    /// Deliver fetched bytes. `parts` are the per-range buffers in request
    /// order (one buffer for a whole-object request).
    pub fn complete(&mut self, request: u32, parts: Vec<Vec<u8>>) {
        self.transport.complete(request, Ok(FetchResponse::Ok(parts.into_iter().map(Bytes::new).collect())));
        self.runtime.run_until_stalled();
    }

    /// Zero-copy single-buffer delivery: takes ownership of `data` directly
    /// into [`Bytes`] without cloning.
    pub fn complete_single(&mut self, request: u32, data: Vec<u8>) {
        self.transport.complete(request, Ok(FetchResponse::Ok(vec![Bytes::new(data)])));
        self.runtime.run_until_stalled();
    }

    pub fn complete_missing(&mut self, request: u32) {
        self.transport.complete(request, Ok(FetchResponse::Missing));
        self.runtime.run_until_stalled();
    }

    pub fn complete_error(&mut self, request: u32, message: &str) {
        self.transport.complete(request, Err(Error::new(message)));
        self.runtime.run_until_stalled();
    }

    /// Pending fetch requests and finished operations since the last poll:
    /// `{ "requests": [{id, url, ranges: [[offset, length], ...]}],
    ///    "done": [{op, ok: true, value} | {op, ok: false, error, code}],
    ///    "pending": <ops still running> }`.
    pub fn poll(&mut self) -> Value {
        self.runtime.run_until_stalled();
        let requests: Vec<Value> = self
            .transport
            .take_requests()
            .into_iter()
            .map(|(id, request)| {
                json!({
                    "id": id,
                    "url": request.url,
                    "ranges": request.ranges.iter().map(|range| json!([range.offset, range.length])).collect::<Vec<_>>()
                })
            })
            .collect();
        let mut done = Vec::new();
        self.ops.retain(|(op, promise, _)| match promise.peek() {
            None => true,
            Some(Ok(value)) => {
                done.push(json!({ "op": op, "ok": true, "value": value }));
                false
            }
            Some(Err(error)) => {
                let mut reply = json!({ "op": op, "ok": false, "error": error.message(), "code": error.code() });
                if let Some(version) = error.minimum_version() {
                    reply["minimumVersion"] = json!(version);
                }
                done.push(reply);
                false
            }
        });
        json!({ "requests": requests, "done": done, "pending": self.ops.len() })
    }

    pub fn pending_ops(&self) -> usize {
        self.ops.len()
    }
}

impl Drop for Session {
    /// Release everything, even with operations in flight. Unfinished tasks
    /// hold engines that hold the runtime that holds the tasks, so without
    /// this a session freed mid-query (`rf_session_free` while a fetch is
    /// unanswered) would leak its whole engine graph.
    fn drop(&mut self) {
        self.ops.clear();
        self.runtime.shutdown();
        let engines = std::mem::take(&mut *self.engines.borrow_mut());
        drop(engines);
        self.transport.cancel_all();
    }
}
