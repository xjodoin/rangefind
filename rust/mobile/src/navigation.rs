//! One navigation context per native client. The network task owns sockets,
//! the engine worker owns all application state and delivery secrets.
use crate::{
    device::Device,
    network::{Incoming, Network},
    routing::Routing,
    threads::Threads,
    traffic::Traffic,
};
use serde_json::{json, Value};

#[derive(Default)]
pub struct Navigation {
    routing: Routing,
    device: Device,
    active: bool,
    available: bool,
    bootstrap: String,
    profile: String,
    region: Option<Value>,
    mesh: Option<Network>,
    threads: Threads,
    traffic: Traffic,
    ticket: Option<String>,
    error: Option<String>,
}
fn merge(dest: &mut Value, value: Value) {
    if let (Some(out), Value::Object(fields)) = (dest.as_object_mut(), value) {
        out.extend(fields.into_iter().filter(|(k, _)| !k.starts_with('_')));
    }
}
impl Navigation {
    pub fn region(&self) -> Option<&Value> {
        self.region.as_ref()
    }
    fn reset(&mut self) {
        self.active = false;
        self.mesh = None;
        self.error = None;
        self.threads = Threads::default();
        self.traffic = Traffic::default();
        self.device.configure("", "");
        self.ticket = None;
    }
    fn open(&mut self, method: &str, p: &Value) -> Result<Value, String> {
        let old_epoch = self.routing.epoch();
        let mut result = self.routing.call(method, p)?;
        self.available = result["routing"] == true;
        self.profile = result["profile"].as_str().unwrap_or("").into();
        let bounds = &result["routeBounds"];
        self.region = (|| {
            Some(json!({
                "lat":(bounds["minLat"].as_f64()?+bounds["maxLat"].as_f64()?)*0.5,
                "lon":(bounds["minLon"].as_f64()?+bounds["maxLon"].as_f64()?)*0.5
            }))
        })();
        let bootstrap = p["pulseMeshBootstrap"]
            .as_str()
            .unwrap_or(&self.bootstrap)
            .to_string();
        if old_epoch != self.routing.epoch() || bootstrap != self.bootstrap {
            self.reset();
        }
        self.bootstrap = bootstrap;
        if method == "init" {
            let info = &p["searchInfo"];
            result["total"] = json!(info["total"].as_u64().unwrap_or(0));
            result["attribution"] = json!(info["attribution"]
                .as_str()
                .unwrap_or("© OpenStreetMap contributors"));
            result["license"] = json!(info["license"].as_str().unwrap_or("ODbL-1.0"));
            result["searchUnavailable"] = info["searchUnavailable"].clone();
        }
        Ok(result)
    }
    fn receive(&mut self) {
        let Some(net) = &mut self.mesh else { return };
        for _ in 0..128 {
            match net.receive() {
                None => break,
                Some(Incoming::SyncResponse(peer, data)) => {
                    self.traffic
                        .sync_response(&peer.to_string(), &data, &self.routing)
                }
                Some(Incoming::SyncRequest(data, channel)) => {
                    if let Some(answer) = self.traffic.sync_respond(&data) {
                        net.respond(answer, channel);
                    }
                }
                Some(Incoming::Forward(peer, data)) => {
                    self.traffic
                        .forward(&peer.to_string(), &data, &self.routing)
                }
                Some(Incoming::Gossip(topic, data, peer)) => {
                    if topic.contains("/1/t/") {
                        let _ = self.device.receive(&topic, &data);
                        let _ = self.threads.receive(&topic, &data);
                    } else {
                        self.traffic
                            .receive(&topic, &peer.to_string(), &data, &self.routing);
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
    fn flush(&mut self) {
        if !self.active {
            return;
        }
        if let Some(network) = &self.mesh {
            let mut topics = self.threads.topics();
            topics.extend(self.device.topics());
            topics.extend(self.traffic.topics());
            let mut publishing = self.threads.publishing();
            publishing.extend(self.device.publishing());
            network.subscribe(topics, publishing);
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
            // In demo mode a follower on this client can consume its own
            // publication. Demo observations never leave the client.
            for (topic, data) in self.threads.drain() {
                let _ = self.threads.receive(&topic, &data);
            }
            for (topic, data) in self.device.drain() {
                let _ = self.device.receive(&topic, &data);
            }
            self.traffic.drain();
        }
    }
    pub fn call(&mut self, method: &str, mut args: Value) -> Result<Value, String> {
        match method {
            "init" | "useRouteBase" => return self.open(method, &args),
            "regionFiles" | "snap" => return self.routing.call(method, &args),
            "route" => {
                self.receive();
                args["_live"] = self.traffic.live();
                let mut result = self.routing.call(method, &args)?;
                self.traffic.follow(&result["primary"]);
                if let Some(primary) = result["primary"].as_object_mut() {
                    primary.remove("_meshEdges");
                }
                if let Some(routes) = result["alternatives"].as_array_mut() {
                    for alt in routes.iter_mut().filter_map(Value::as_object_mut) {
                        alt.remove("_meshEdges");
                    }
                }
                self.flush();
                return Ok(result);
            }
            "device" | "pulseMesh" => {}
            _ => return Err("Unknown navigation method".into()),
        }
        self.receive();
        if matches!(args["action"].as_str(), Some("ticketQr" | "reseal"))
            && args["ticket"].as_str().is_none_or(str::is_empty)
        {
            args["ticket"] = json!(self.ticket);
        }
        let result = if method == "device" {
            self.device.call(&args)
        } else {
            self.pulse(args)
        };
        self.flush();
        result
    }
    fn status(&self, extra: Value) -> Value {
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
            json!({"available":self.active,"mode":mode,"error":self.error,
            "peers":self.mesh.as_ref().map_or(0,Network::peers),"bondedPeers":self.mesh.as_ref().map_or(0,Network::bonded),
            "profile":"reticent","transport":if self.mesh.is_some(){"wire"}else{"loopback"},
            "epoch":self.routing.epoch().get(..16).unwrap_or("")}),
        );
        merge(&mut status, extra);
        status
    }
    fn pulse(&mut self, mut args: Value) -> Result<Value, String> {
        let epoch = self.routing.epoch();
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
                if action == "location" {
                    args["snap"] = self.routing.call("snap", &args).unwrap_or_default();
                }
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
                // Only a verified device ticket may provide publisher material.
                // Keep the secret confined to this call. Never forward host
                // fields as a verification result or return the private object.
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
                args["_position"] = Value::Null;
                args["_route"] = Value::Null;
                if let Some((leaf, geom, ratio)) = self.threads.followed_position() {
                    if let Ok((lat, lon)) = self.routing.locate(leaf, geom, ratio) {
                        args["_position"] = json!({"lat":lat,"lon":lon});
                        if action == "followedEta" {
                            let request = json!({"from":args["_position"],"to":{"lat":args["lat"],"lon":args["lon"]},"alternatives":0,"_live":self.traffic.live()});
                            if let Ok(route) = self.routing.call("route", &request) {
                                args["_route"] = json!({"seconds":route["primary"]["seconds"],"profile":self.profile,"liveApplied":route["live"]["applied"]});
                            }
                        }
                    }
                }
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
