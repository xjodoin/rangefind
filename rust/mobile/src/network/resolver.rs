//! Resolve inside the websocket transport so SNI still uses the DNS name.
//! Mobile OS resolvers honor VPN and per-network settings, even on Android
//! where there is no /etc/resolv.conf.
use libp2p::{
    core::transport::{DialOpts, ListenerId, TransportError, TransportEvent},
    multiaddr::Protocol,
    tcp, Multiaddr, Transport,
};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
type Tcp = tcp::tokio::Transport;
#[derive(Default)]
pub struct Resolver(Tcp);
impl Transport for Resolver {
    type Output = <Tcp as Transport>::Output;
    type Error = io::Error;
    type Dial = <Tcp as Transport>::Dial;
    type ListenerUpgrade = <Tcp as Transport>::ListenerUpgrade;
    fn listen_on(
        &mut self,
        id: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<io::Error>> {
        self.0.listen_on(id, addr)
    }
    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.0.remove_listener(id)
    }
    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Pin::new(&mut self.0).poll(cx)
    }
    fn dial(
        &mut self,
        addr: Multiaddr,
        opts: DialOpts,
    ) -> Result<Self::Dial, TransportError<io::Error>> {
        let (name, v4, v6) = match addr.iter().next() {
            Some(Protocol::Dns4(name)) => (name.into_owned(), true, false),
            Some(Protocol::Dns6(name)) => (name.into_owned(), false, true),
            Some(Protocol::Dns(name)) => (name.into_owned(), true, true),
            _ => return self.0.dial(addr, opts),
        };
        Ok(Box::pin(async move {
            let mut error = io::Error::other("No matching address");
            // Reuse one TCP transport instance across candidate IPs.
            let mut transport = Tcp::default();
            for address in tokio::net::lookup_host((name.as_str(), 0)).await? {
                if address.is_ipv4() && !v4 || address.is_ipv6() && !v6 {
                    continue;
                }
                let Some(ip) = addr.replace(0, |_| Some(Protocol::from(address.ip()))) else {
                    continue;
                };
                if let Ok(dial) = transport.dial(ip, opts) {
                    match dial.await {
                        Ok(stream) => return Ok(stream),
                        Err(e) => error = e,
                    }
                }
            }
            Err(error)
        }))
    }
}
