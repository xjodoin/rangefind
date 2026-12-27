//! Split-lane navigation state per native client. Network I/O runs on the
//! shared Tokio runtime; `MeshState` holds device credentials, threads, and
//! traffic behind its own lock, independent of the Search and Routing lanes.
use crate::{
    device::Device,
    network::{Incoming, Network},
    routing::{LiveState, MeshEdge, SegmentView},
    threads::Threads,
    traffic::Traffic,
};
use rustc_hash::FxHashMap;
use serde_json::{json, Value};

#[derive(Default)]
pub struct MeshState {
    pub device: Device,
    pub active: bool,
    pub available: bool,
    pub bootstrap: String,
    pub profile: String,
    pub epoch: String,
    pub mesh: Option<Network>,
    pub threads: Threads,
    pub traffic: Traffic,
    pub ticket: Option<String>,
    pub error: Option<String>,
    pub segment_view: SegmentView,
    // Subscription change tracking to avoid rebuilding/resending 1,152 topics per call.
    last_traffic_ver: u64,
    last_thread_topics: Vec<String>,
    last_device_topics: Vec<String>,
    last_publishing: Vec<String>,
}

fn merge(dest: &mut Value, value: Value) {
    if let (Some(out), Value::Object(fields)) = (dest.as_object_mut(), value) {
        out.extend(fields.into_iter().filter(|(k, _)| !k.starts_with('_')));
    }
}

impl MeshState {
    pub fn reset(&mut self) {
        self.active = false;
        self.mesh = None;
        self.error = None;
        self.threads = Threads::default();
        self.traffic = Traffic::default();
        self.device.configure("", "");
        self.ticket = None;
        self.last_traffic_ver = 0;
        self.last_thread_topics.clear();
        self.last_device_topics.clear();
        self.last_publishing.clear();
    }

    pub fn sync_route_open(
        &mut self,
        new_epoch: String,
        new_bootstrap: Option<&str>,
        available: bool,
        profile: String,
        segment_view: SegmentView,
    ) {
        let next_bootstrap = new_bootstrap
            .map(str::to_owned)
            .unwrap_or_else(|| self.bootstrap.clone());
        if self.epoch != new_epoch || next_bootstrap != self.bootstrap {
            self.reset();
        }
        self.epoch = new_epoch;
        self.bootstrap = next_bootstrap;
        self.available = available;
        self.profile = profile;
        self.segment_view = segment_view;
    }

    pub fn receive(&mut self) {
        let Some(net) = &mut self.mesh else { return };
        let view = &self.segment_view;
        for _ in 0..128 {
            match net.receive() {
                None => break,
                Some(Incoming::SyncResponse(peer, data)) => {
                    self.traffic.sync_response(&peer.to_string(), &data, view)
                }
                Some(Incoming::SyncRequest(data, channel)) => {
                    if let Some(answer) = self.traffic.sync_respond(&data) {
                        net.respond(answer, channel);
                    }
                }
                Some(Incoming::Forward(peer, data)) => {
                    self.traffic.forward(&peer.to_string(), &data, view)
                }
                Some(Incoming::Gossip(topic, data, peer)) => {
                    if topic.contains("/1/t/") {
                        let _ = self.device.receive(&topic, &data);
                        let _ = self.threads.receive(&topic, &data);
                    } else {
                        self.traffic
                            .receive(&topic, &peer.to_string(), &data, view);
                    }
                }
                Some(Incoming::Request(data, channel)) => {
                    if let Some(answer) = self.threads.respond(&data) {
                        net.respond(answer, channel);
                    }
                }
                Some(Incoming::Response(data)) => self.threads.response(&data),
            }
        }
    }

    pub fn live_states(&self) -> FxHashMap<(u64, u64), LiveState> {
        self.traffic.live_states()
    }

    pub fn follow_edges(&mut self, edges: Vec<MeshEdge>) {
        self.traffic.follow_edges(edges);
    }

    pub fn flush(&mut self) {
        if !self.active {
            return;
        }
        if let Some(network) = &self.mesh {
            let thread_topics = self.threads.topics();
            let device_topics = self.device.topics();
            let mut publishing = self.threads.publishing();
            publishing.extend(self.device.publishing());
            let (traffic_ver, traffic_topics) = self.traffic.topics_cached();
            let changed = traffic_ver != self.last_traffic_ver
                || thread_topics != self.last_thread_topics
                || device_topics != self.last_device_topics
                || publishing != self.last_publishing;
            if changed {
                let mut topics = Vec::with_capacity(
                    thread_topics.len() + device_topics.len() + traffic_topics.len(),
                );
                topics.extend(thread_topics.iter().cloned());
                topics.extend(device_topics.iter().cloned());
                topics.extend(traffic_topics.iter().cloned());
                network.subscribe(topics, publishing.clone());
                self.last_traffic_ver = traffic_ver;
                self.last_thread_topics = thread_topics;
                self.last_device_topics = device_topics;
                self.last_publishing = publishing;
            }
            for (topic, data) in self
                .threads
                .drain()
                .into_iter()
                .chain(self.device.drain())
                .chain(self.traffic.drain())
            {
                if !network.publish(topic, data) {
                    self.error = Some("Mesh output queue full".into());
                }
            }
            for req in self.traffic.forwards() {
                network.request(req);
            }
            if network.bonded() > 0 {
                for req in self.traffic.sync_requests() {
                    network.request(req);
                }
            }
            if network.peers() > 0 {
                for req in self.threads.requests() {
                    network.request(req);
                }
            }
        } else {
            for (topic, data) in self.threads.drain() {
                let _ = self.threads.receive(&topic, &data);
            }
            for (topic, data) in self.device.drain() {
                let _ = self.device.receive(&topic, &data);
            }
            self.traffic.drain();
        }
    }

    pub fn inject_ticket_if_missing(&self, args: &mut Value) {
        if matches!(args["action"].as_str(), Some("ticketQr" | "reseal"))
            && args["ticket"].as_str().is_none_or(str::is_empty)
        {
            args["ticket"] = json!(self.ticket);
        }
    }

    pub fn status(&self, extra: Value) -> Value {
        let mut status = self.traffic.status();
        merge(&mut status, self.threads.status());
        let mode = if !self.active {
            "off"
        } else if self.mesh.is_some() {
            "mesh"
        } else {
            "demo"
        };
        merge(
            &mut status,
            json!({
                "available": self.active,
                "mode": mode,
                "error": self.error,
                "peers": self.mesh.as_ref().map_or(0, Network::peers),
                "bondedPeers": self.mesh.as_ref().map_or(0, Network::bonded),
                "profile": "reticent",
                "transport": if self.mesh.is_some() { "wire" } else { "loopback" },
                "epoch": self.epoch.get(..16).unwrap_or("")
            }),
        );
        merge(&mut status, extra);
        status
    }

    pub fn call_device(&mut self, mut args: Value) -> Result<Value, String> {
        self.receive();
        self.inject_ticket_if_missing(&mut args);
        let result = self.device.call(&args);
        self.flush();
        result
    }

    pub fn followed_position(&self) -> Option<(u64, u64, u16)> {
        self.threads.followed_position()
    }

    pub fn pulse(&mut self, mut args: Value) -> Result<Value, String> {
        let epoch = self.epoch.clone();
        let action = args["action"].as_str().unwrap_or("status").to_owned();
        let demo = self.mesh.is_none();
        let mut extra = json!({});
        match action.as_str() {
            "classify" | "describeOffer" | "describeJob" | "ticketQr" => {
                return self.device.ticket(&args, &epoch)
            }
            "start" if !self.active => {
                if !self.available || epoch.len() != 64 {
                    self.error = Some("No route index".into());
                    return Ok(self.status(extra));
                }
                self.error = None;
                if args["mode"] != "demo" && !self.bootstrap.is_empty() {
                    match Network::start(&self.bootstrap, &epoch) {
                        Ok(net) => self.mesh = Some(net),
                        Err(error) => {
                            self.error = Some(error);
                            return Ok(self.status(extra));
                        }
                    }
                } else if args["mode"] == "mesh" {
                    self.error = Some("No keeper configured".into());
                    return Ok(self.status(extra));
                }
                self.device.configure(&epoch, &self.bootstrap);
                self.threads.call(&json!({"action":"status"}), &epoch)?;
                self.active = true;
                self.traffic.call(&args, &epoch, self.mesh.is_none())?;
            }
            "stop" => self.reset(),
            "traffic" | "incidents" => return self.traffic.call(&args, &epoch, demo),
            "status" | "start" => {}
            _ if !self.active => extra = json!({"lastAction":{"emitted":false,"reason":"no-mesh"}}),
            "tick" | "location" => {
                let update = self.threads.call(&args, &epoch)?;
                args["forwarderAvailable"] =
                    json!(self.mesh.as_ref().is_some_and(|n| n.bonded() > 0));
                args["contributeTraffic"] = json!(update["contributeTraffic"] == true);
                self.traffic.call(&args, &epoch, demo)?;
            }
            "report" | "answer" | "contribute" | "simulate" => {
                extra = self.traffic.call(&args, &epoch, demo)?
            }
            "acceptJob" => {
                let mut verified = self.device.ticket(&args, &epoch)?;
                if verified["lastAction"]["emitted"] != true {
                    return Ok(self.status(verified));
                }
                verified["action"] = json!("acceptJob");
                for key in ["baseUrl", "travelMode"] {
                    verified[key] = args[key].take();
                }
                extra = self.threads.call(&verified, &epoch)?;
                if let Some(net) = &self.mesh {
                    net.catch_up(self.threads.requests(), |reply| {
                        self.threads.response(reply)
                    });
                    merge(&mut extra, self.threads.status());
                }
                self.ticket = extra["ticket"].as_str().map(str::to_owned);
            }
            "followed" | "followedEta" => {
                extra = self.threads.call(&args, &epoch)?;
            }
            "shareDrive" | "endDrive" | "markStop" | "followDrive" | "stopFollowing" => {
                extra = self.threads.call(&args, &epoch)?;
                if action == "shareDrive" || action == "endDrive" {
                    self.ticket = None;
                }
            }
            _ => return Err("Unknown PulseMesh action".into()),
        }
        Ok(self.status(extra))
    }
}
