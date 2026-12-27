//! A mobile peer uses a relay reservation and anonymous GossipSub. The
//! engine only accepts application payloads after protocol validation.
//! Compiled out cleanly when built with `--no-default-features`.
#[cfg(feature = "mesh")]
mod bond;
#[cfg(feature = "mesh")]
mod resolver;
#[cfg(feature = "mesh")]
mod wire;

#[cfg(feature = "mesh")]
mod imp {
    use super::{bond, resolver, wire};
    use futures::StreamExt;
    use libp2p::{
        core::upgrade,
        gossipsub as gossip, identify, kad,
        multiaddr::Protocol,
        noise, relay, request_response as rr,
        swarm::{NetworkBehaviour, SwarmEvent},
        websocket, yamux, Multiaddr, PeerId, StreamProtocol, Swarm, SwarmBuilder, Transport,
    };
    use sha2::{Digest, Sha256};
    use std::{
        collections::HashSet,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };
    use tokio::sync::mpsc;

    type Channel = rr::ResponseChannel<Vec<u8>>;
    pub enum Incoming {
        Gossip(String, Vec<u8>, PeerId),
        Forward(PeerId, Vec<u8>),
        SyncRequest(Vec<u8>, Channel),
        SyncResponse(PeerId, Vec<u8>),
        Request(Vec<u8>, Channel),
        Response(Vec<u8>),
    }
    enum Command {
        Subscribe(HashSet<String>, HashSet<String>),
        CatchUp(Vec<Vec<u8>>, std::sync::mpsc::SyncSender<Vec<u8>>),
        Publish(String, Vec<u8>),
        Request(Vec<u8>),
        Respond(Vec<u8>, Channel),
    }
    #[derive(Default)]
    struct Connections {
        peers: AtomicUsize,
        bonded: AtomicUsize,
    }
    pub struct Network {
        tx: mpsc::Sender<Command>,
        rx: mpsc::Receiver<Incoming>,
        stats: Arc<Connections>,
    }
    impl Network {
        pub fn start(address: &str, epoch: &str) -> Result<Self, String> {
            let epoch: [u8; 32] = hex::decode(epoch)
                .map_err(|_| "Invalid epoch")?
                .try_into()
                .map_err(|_| "Invalid epoch")?;
            let addr = address.parse::<Multiaddr>().map_err(|e| e.to_string())?;
            let Some(Protocol::P2p(keeper)) = addr.iter().last() else {
                return Err("Missing keeper peer ID".into());
            };
            let (tx, cmd) = mpsc::channel(128);
            let (events, rx) = mpsc::channel(128);
            let stats = Arc::new(Connections::default());
            let metrics = stats.clone();
            let (ready, started) = std::sync::mpsc::sync_channel(1);
            // Spawn onto the shared Tokio runtime instead of creating a new runtime/thread per client.
            crate::io::runtime().spawn(async move {
                let mut swarm = match connect(&addr, keeper) {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = ready.send(Err(e.to_string()));
                        return;
                    }
                };
                let _ = ready.send(Ok(()));
                drive(&mut swarm, keeper, addr, cmd, events, metrics, epoch).await;
            });
            started
                .recv_timeout(Duration::from_secs(4))
                .map_err(|e| e.to_string())??;
            Ok(Self { tx, rx, stats })
        }
        pub fn bonded(&self) -> usize {
            self.stats.bonded.load(Ordering::Relaxed)
        }
        pub fn peers(&self) -> usize {
            self.stats.peers.load(Ordering::Relaxed)
        }
        pub fn receive(&mut self) -> Option<Incoming> {
            self.rx.try_recv().ok()
        }
        pub fn subscribe(&self, topics: Vec<String>, publish: Vec<String>) {
            let _ = self.tx.try_send(Command::Subscribe(
                topics.into_iter().collect(),
                publish.into_iter().collect(),
            ));
        }
        pub fn catch_up(&self, requests: Vec<Vec<u8>>, mut accept: impl FnMut(&[u8])) {
            if requests.is_empty() || self.peers() == 0 {
                return;
            }
            let (tx, rx) = std::sync::mpsc::sync_channel(8);
            if self.tx.try_send(Command::CatchUp(requests, tx)).is_err() {
                return;
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while let Ok(bytes) =
                rx.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            {
                accept(&bytes);
            }
        }
        pub fn publish(&self, topic: String, bytes: Vec<u8>) -> bool {
            self.tx.try_send(Command::Publish(topic, bytes)).is_ok()
        }
        pub fn request(&self, data: Vec<u8>) {
            let _ = self.tx.try_send(Command::Request(data));
        }
        pub fn respond(&self, data: Vec<u8>, chan: Channel) {
            let _ = self.tx.try_send(Command::Respond(data, chan));
        }
    }
    #[derive(NetworkBehaviour)]
    struct Protocols {
        relay: relay::client::Behaviour,
        identify: identify::Behaviour,
        gossip: gossip::Behaviour,
        kad: kad::Behaviour<kad::store::MemoryStore>,
        sync: rr::Behaviour<wire::Frames>,
        bond: rr::Behaviour<wire::Frames>,
        thread: rr::Behaviour<wire::Frames>,
        photo: rr::Behaviour<wire::Frames>,
    }
    fn stream(protocol: &'static str) -> rr::Behaviour<wire::Frames> {
        rr::Behaviour::new(
            [(StreamProtocol::new(protocol), rr::ProtocolSupport::Full)],
            rr::Config::default().with_max_concurrent_streams(8),
        )
    }
    fn connect(
        addr: &Multiaddr,
        keeper: PeerId,
    ) -> Result<Swarm<Protocols>, Box<dyn std::error::Error>> {
        let keys = libp2p::identity::Keypair::generate_ed25519();
        let local = keys.public().to_peer_id();
        let ws = websocket::Config::new(resolver::Resolver::default())
            .upgrade(upgrade::Version::V1Lazy)
            .authenticate(noise::Config::new(&keys)?)
            .multiplex(yamux::Config::default());
        let mut kad = kad::Behaviour::with_config(
            local,
            kad::store::MemoryStore::new(local),
            kad::Config::new(StreamProtocol::new("/rangefind/pulsemesh/kad/1")),
        );
        kad.set_mode(Some(kad::Mode::Client));
        kad.add_address(&keeper, addr.clone());
        let config = gossip::ConfigBuilder::default()
            .validation_mode(gossip::ValidationMode::Anonymous)
            .validate_messages()
            .message_id_fn(|message| {
                gossip::MessageId::from(Sha256::digest(&message.data)[..20].to_vec())
            })
            .build()?;
        let gossip = gossip::Behaviour::new(gossip::MessageAuthenticity::Anonymous, config)?;
        let mut swarm = SwarmBuilder::with_existing_identity(keys)
            .with_tokio()
            .with_tcp(
                Default::default(),
                noise::Config::new,
                yamux::Config::default,
            )?
            .with_other_transport(|_| ws)?
            .with_relay_client(noise::Config::new, yamux::Config::default)?
            .with_behaviour(|key, relay| Protocols {
                relay,
                gossip,
                kad,
                identify: identify::Behaviour::new(identify::Config::new(
                    "/ipfs/0.1.0".into(),
                    key.public(),
                )),
                sync: stream("/rangefind/pulsemesh/1/sync"),
                bond: stream("/rangefind/pulsemesh/1/bond"),
                thread: stream("/rangefind/pulsemesh/1/thread"),
                photo: stream("/rangefind/pulsemesh/1/photo"),
            })?
            .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(90)))
            .build();
        swarm.dial(addr.clone())?;
        Ok(swarm)
    }
    fn rendezvous(topic: &str) -> kad::RecordKey {
        let mut key = vec![0x12, 0x20];
        key.extend_from_slice(&Sha256::digest(Sha256::digest(topic.as_bytes())));
        kad::RecordKey::from(key)
    }
    fn discover(p: &mut Protocols, topic: &str, advertise: bool) {
        if topic.contains("/1/t/") || topic.contains("/1/p/") {
            let key = rendezvous(topic);
            if advertise {
                let _ = p.kad.start_providing(key.clone());
            }
            p.kad.get_providers(key);
        }
    }
    async fn drive(
        swarm: &mut Swarm<Protocols>,
        keeper: PeerId,
        address: Multiaddr,
        mut cmd: mpsc::Receiver<Command>,
        events: mpsc::Sender<Incoming>,
        stats: Arc<Connections>,
        epoch: [u8; 32],
    ) {
        let me = *swarm.local_peer_id();
        let mut cursor = rand::random::<usize>();
        let mut bonded = std::collections::HashMap::new();
        let mut current = None::<Vec<u8>>;
        let mut minted = None;
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(1);
        let mut refresh = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(2),
            Duration::from_secs(20),
        );
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut topics = HashSet::<String>::new();
        let mut publishing = HashSet::<String>::new();
        let mut pending = std::collections::HashMap::new();
        let relay = address.clone().with(Protocol::P2pCircuit);
        let mut reservation = None;
        loop {
            tokio::select! {
                Some(proof)=rx.recv()=>{
                    for peer in swarm.connected_peers().copied().collect::<Vec<_>>(){
                        swarm.behaviour_mut().bond.send_request(&peer,proof.clone());
                    }
                    current=Some(proof);
                }
                _=refresh.tick()=>{
                    let day=bond::bucket(me);
                    if minted!=Some(day)&&swarm.is_connected(&keeper){
                        minted=Some(day);
                        let out=tx.clone();
                        tokio::task::spawn_blocking(move||{
                            if let Some(bytes)=bond::mint(me,epoch,day,||out.is_closed()){let _=out.blocking_send(bytes);}
                        });
                    }
                    bonded.retain(|peer,t|swarm.is_connected(peer)&&bond::current(*t));
                    stats.bonded.store(bonded.len(),Ordering::Relaxed);
                    if !swarm.is_connected(&keeper){
                        let _=swarm.dial(address.clone());
                    } else if reservation.is_none() {
                        reservation=swarm.listen_on(relay.clone()).ok();
                    }
                    for topic in &topics{discover(swarm.behaviour_mut(),topic,publishing.contains(topic));}
                }
                msg=cmd.recv()=>match msg{
                    None=>break,
                    Some(Command::CatchUp(requests,reply))=>{
                        let peers=swarm.connected_peers().copied().take(8).collect::<Vec<_>>();
                        for request in requests {
                            for peer in &peers{
                                let id=swarm.behaviour_mut().thread.send_request(peer,request.clone());
                                pending.insert(id,reply.clone());
                            }
                        }
                    }
                    Some(Command::Subscribe(next,offered))=>{
                        let p=swarm.behaviour_mut();
                        for topic in topics.difference(&next){
                            p.gossip.unsubscribe(&gossip::IdentTopic::new(topic));
                        }
                        for topic in publishing.difference(&offered){
                            p.kad.stop_providing(&rendezvous(topic));
                        }
                        for topic in offered.difference(&publishing){
                            discover(p,topic,true);
                        }
                        for topic in next.difference(&topics){
                            let _=p.gossip.subscribe(&gossip::IdentTopic::new(topic));
                            if !offered.contains(topic){discover(p,topic,false);}
                        }
                        if next.difference(&topics).any(|s|s.contains("/1/t/")){
                            refresh.reset_after(Duration::from_secs(2));
                        }
                        publishing=offered;
                        topics=next;
                    }
                    Some(Command::Publish(topic,data))=>{
                        let _=swarm.behaviour_mut().gossip.publish(gossip::IdentTopic::new(topic),data);
                    }
                    Some(Command::Request(data)) if matches!(data.get(..4),Some(b"PMF1"|b"PMG1"|b"PMQ1"))=>{
                        let candidates:Vec<_>=bonded.iter().filter_map(|(peer,end)|(bond::current(*end)&&swarm.is_connected(peer)).then_some(*peer)).take(8).collect();
                        if !candidates.is_empty(){
                            swarm.behaviour_mut().sync.send_request(&candidates[cursor%candidates.len()],data);
                            cursor=cursor.wrapping_add(1);
                        }
                    }
                    Some(Command::Request(data))=>{
                        for peer in swarm.connected_peers().copied().take(8).collect::<Vec<_>>(){
                            let p=swarm.behaviour_mut();
                            let stream=if data.starts_with(b"PMR1"){&mut p.thread}else{&mut p.photo};
                            stream.send_request(&peer,data.clone());
                        }
                    }
                    Some(Command::Respond(data,channel))=>{
                        let p=swarm.behaviour_mut();
                        let stream=match data.get(..4){
                            Some(b"PMM1")=>&mut p.thread,
                            Some(b"PMD1"|b"PMN1"|b"PMS1")=>&mut p.sync,
                            _=>&mut p.photo,
                        };
                        let _=stream.send_response(channel,data);
                    }
                },
                event=swarm.select_next_some()=>match event{
                    SwarmEvent::ConnectionEstablished{peer_id,..}=>{
                        stats.peers.store(swarm.connected_peers().count(),Ordering::Relaxed);
                        if let Some(proof)=&current{swarm.behaviour_mut().bond.send_request(&peer_id,proof.clone());}
                        if peer_id==keeper&&reservation.is_none(){reservation=swarm.listen_on(relay.clone()).ok();}
                    }
                    SwarmEvent::ListenerClosed{listener_id,..} if Some(listener_id)==reservation=>reservation=None,
                    SwarmEvent::ConnectionClosed{peer_id,num_established:0,..}=>{
                        bonded.remove(&peer_id);
                        stats.bonded.store(bonded.len(),Ordering::Relaxed);
                        stats.peers.store(swarm.connected_peers().count(),Ordering::Relaxed);
                    }
                    SwarmEvent::NewListenAddr{address,..} if address.iter().any(|p|p==Protocol::P2pCircuit)=>{
                        swarm.add_external_address(address);
                        for topic in &topics{discover(swarm.behaviour_mut(),topic,publishing.contains(topic));}
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Kad(kad::Event::OutboundQueryProgressed{result:kad::QueryResult::GetProviders(Ok(kad::GetProvidersOk::FoundProviders{providers,..})),..}))=>{
                        for peer in providers{
                            if peer!=*swarm.local_peer_id()&&!swarm.is_connected(&peer)&&swarm.connected_peers().count()<24{
                                let _=swarm.dial(relay.clone().with(Protocol::P2p(peer)));
                            }
                        }
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Gossip(gossip::Event::Message{propagation_source,message,message_id}))=>{
                        swarm.behaviour_mut().gossip.report_message_validation_result(&message_id,&propagation_source,gossip::MessageAcceptance::Ignore);
                        let name=message.topic.as_str();
                        let private=name.contains("/1/t/")||name.contains("/1/p/");
                        if topics.contains(name)&&(private||bonded.get(&propagation_source).is_some_and(|e|bond::current(*e))){
                            let _=events.try_send(Incoming::Gossip(message.topic.to_string(),message.data,propagation_source));
                        }
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Sync(rr::Event::Message{peer,message,..}))=>{
                        if bonded.get(&peer).is_some_and(|e|bond::current(*e)){
                            let event=match message {
                                rr::Message::Request{request,..} if request.starts_with(b"PMF1")=>Incoming::Forward(peer,request),
                                rr::Message::Request{request,channel,..}=>Incoming::SyncRequest(request,channel),
                                rr::Message::Response{response,..}=>Incoming::SyncResponse(peer,response),
                            };
                            let _=events.try_send(event);
                        }
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Bond(rr::Event::Message{peer,message:rr::Message::Request{request,..},..}))=>{
                        if let Some(end)=bond::verify(peer,&epoch,&request){
                            bonded.insert(peer,end);
                            stats.bonded.store(bonded.len(),Ordering::Relaxed);
                        }
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Thread(rr::Event::OutboundFailure{request_id,..}))=>{
                        pending.remove(&request_id);
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Thread(rr::Event::Message{message:rr::Message::Response{request_id,response},..}))=>{
                        if let Some(reply)=pending.remove(&request_id){
                            let _=reply.try_send(response);
                        }else{
                            let _=events.try_send(Incoming::Response(response));
                        }
                    }
                    SwarmEvent::Behaviour(ProtocolsEvent::Thread(rr::Event::Message{message,..})|ProtocolsEvent::Photo(rr::Event::Message{message,..}))=>{
                        let _=events.try_send(match message{
                            rr::Message::Request{request,channel,..}=>Incoming::Request(request,channel),
                            rr::Message::Response{response,..}=>Incoming::Response(response)
                        });
                    }
                    _=>{}
                }
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn anonymous_network_rejects_invalid_bootstrap() {
            assert!(Network::start("/ip4/127.0.0.1/tcp/42", &"ab".repeat(32)).is_err());
        }

        #[test]
        #[ignore = "Requires a reachable libp2p keeper"]
        fn keeper_handshake() {
            let address = std::env::var("RANGEFIND_TEST_KEEPER").unwrap();
            let network = Network::start(&address, &"ab".repeat(32)).unwrap();
            for _ in 0..120 {
                if network.peers() > 0 {
                    return;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            panic!("Keeper connection timed out")
        }
    }
}

#[cfg(not(feature = "mesh"))]
mod imp {
    pub struct Channel;
    pub enum Incoming {
        Gossip(String, Vec<u8>, String),
        Forward(String, Vec<u8>),
        SyncRequest(Vec<u8>, Channel),
        SyncResponse(String, Vec<u8>),
        Request(Vec<u8>, Channel),
        Response(Vec<u8>),
    }
    pub struct Network;
    impl Network {
        pub fn start(_address: &str, _epoch: &str) -> Result<Self, String> {
            Err("PulseMesh network support is disabled in this build".into())
        }
        pub fn bonded(&self) -> usize {
            0
        }
        pub fn peers(&self) -> usize {
            0
        }
        pub fn receive(&mut self) -> Option<Incoming> {
            None
        }
        pub fn subscribe(&self, _topics: Vec<String>, _publish: Vec<String>) {}
        pub fn catch_up(&self, _requests: Vec<Vec<u8>>, _accept: impl FnMut(&[u8])) {}
        pub fn publish(&self, _topic: String, _bytes: Vec<u8>) -> bool {
            false
        }
        pub fn request(&self, _data: Vec<u8>) {}
        pub fn respond(&self, _data: Vec<u8>, _chan: Channel) {}
    }
}

pub use imp::{Incoming, Network};
