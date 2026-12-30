//! Dialing a listed peer: connect, handshake, link, and redial once the link ends, backing off until a link settles.
//!
//! Each listed `host:port` is resolved when the server starts and again every `resolve_every`; every address it
//! yields gets a dialer.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::future::join_all;
use futures_util::stream::FuturesUnordered;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use tokio::net::{TcpStream, lookup_host};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use super::config::PeerEntry;
use super::handshake::{self, Refusal};
use super::socket::PeerSocket;
use super::{Activity, Mesh, NodeId, lock};
use crate::server::Readiness;

/// Which addresses are dialed, and which node answered at each.
///
/// Pure bookkeeping: the resolver feeds it what DNS says and the dialers what the handshakes say.
pub(super) struct Directory {
    me: NodeId,
    /// The addresses each entry last resolved to.
    entries: HashMap<PeerEntry, Vec<SocketAddr>>,
    /// The addresses being dialed, each with a flag that clears when the address drops out of DNS.
    dialing: HashMap<SocketAddr, Arc<AtomicBool>>,
    /// The node that last answered at each address; this server's own, for addresses that turned out to be its own.
    answered: HashMap<SocketAddr, NodeId>,
}

/// Something worth telling the operator about an address.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Warning {
    ChangingNodes {
        address: SocketAddr,
        before: NodeId,
        after: NodeId,
    },
}

impl Directory {
    pub(super) fn new(me: NodeId) -> Directory {
        Directory {
            me,
            entries: HashMap::new(),
            dialing: HashMap::new(),
            answered: HashMap::new(),
        }
    }

    /// Takes what `entry` now resolves to. Returns the addresses to start dialing; those no longer returned by any
    /// entry stop being dialed, while links already open to them stay.
    pub(super) fn resolved(&mut self, entry: &PeerEntry, addresses: Vec<SocketAddr>) -> Vec<SocketAddr> {
        self.entries.insert(entry.clone(), addresses.clone());
        let wanted: HashSet<SocketAddr> = self.entries.values().flatten().copied().collect();
        self.dialing.retain(|address, flag| {
            let keep = wanted.contains(address);
            if !keep {
                flag.store(false, Ordering::Relaxed);
            }
            keep
        });

        let mut added = Vec::new();
        for address in addresses {
            if let Entry::Vacant(vacant) = self.dialing.entry(address) {
                vacant.insert(Arc::new(AtomicBool::new(true)));
                added.push(address);
            }
        }

        added
    }

    /// The addresses being dialed.
    // Only the tests read it.
    #[cfg(test)]
    pub(super) fn dialing(&self) -> HashSet<SocketAddr> {
        self.dialing.keys().copied().collect()
    }

    /// Whether `address` is still dialed: the flag its dialer checks between attempts.
    pub(super) fn wanted(&self, address: SocketAddr) -> Option<Arc<AtomicBool>> {
        self.dialing.get(&address).cloned()
    }

    /// Notes that `address` turned out to be this server's own.
    pub(super) fn myself(&mut self, address: SocketAddr) {
        self.answered.insert(address, self.me.clone());
    }

    /// Notes that `node` answered at `address`. A warning when another node answered there before and is still
    /// `live`: a load balancer is probably listed. A server restarted at the address has a new node ID, but the
    /// old one is no longer live.
    pub(super) fn answered(
        &mut self,
        address: SocketAddr,
        node: &NodeId,
        live: impl Fn(&NodeId) -> bool,
    ) -> Option<Warning> {
        let before = self.answered.insert(address, node.clone())?;

        (before != *node && live(&before)).then(|| Warning::ChangingNodes {
            address,
            before,
            after: node.clone(),
        })
    }
}

/// Resolves every listed entry now and every `resolve_every`, dialing each address that is new, until the server
/// stops. Marks the server ready once the first dials have ended.
pub(super) async fn resolve(mesh: Arc<Mesh>, readiness: Arc<watch::Sender<Readiness>>) {
    let timing = mesh.settings.timing.clone();
    let mut dialers = JoinSet::new();
    let mut lookups = FuturesUnordered::new();
    let mut rounds = interval(timing.resolve_every);
    rounds.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // The first round's lookups still to finish, and the first dial attempts they started...
    let mut first = Some((mesh.settings.peers.len(), Vec::new()));
    if mesh.settings.peers.is_empty() {
        ready(&readiness);
    }
    let mut round = 0u32;

    loop {
        tokio::select! {
            _ = rounds.tick() => {
                // Dialers that ended, having reached this server itself, are done...
                while dialers.try_join_next().is_some() {}
                // Each lookup is handled as it finishes, so a name that hangs delays only itself...
                for entry in &mesh.settings.peers {
                    lookups.push(lookup(entry.clone(), round, timing.dial_timeout));
                }
                round += 1;
            }
            Some((entry, round, result)) = lookups.next() => {
                let mut attempts = Vec::new();
                match result {
                    // A name that fails to resolve keeps the addresses it had, which may only be a hiccup...
                    Ok(addresses) if addresses.is_empty() => mesh.resolve_failed(&entry, "no addresses".into()),
                    Err(reason) => mesh.resolve_failed(&entry, reason),
                    Ok(addresses) => {
                        let added = lock(&mesh.directory).resolved(&entry, addresses);
                        for address in added {
                            let Some(wanted) = lock(&mesh.directory).wanted(address) else {
                                continue;
                            };
                            let (ended, attempt) = oneshot::channel();
                            attempts.push(attempt);
                            dialers.spawn(dial(Arc::clone(&mesh), address, wanted, ended));
                        }
                    }
                }

                if round == 0
                    && let Some((left, first_attempts)) = &mut first
                {
                    first_attempts.append(&mut attempts);
                    *left -= 1;
                    if *left == 0 {
                        let (_, first_attempts) = first.take().expect("the first round is in progress");
                        let readiness = Arc::clone(&readiness);
                        // A dialer that ends drops its sender, which counts as its first attempt having ended...
                        dialers.spawn(async move {
                            join_all(first_attempts).await;
                            ready(&readiness);
                        });
                    }
                }
            }
        }
    }
}

/// Looks up `entry`, giving up after `within`.
async fn lookup(entry: PeerEntry, round: u32, within: Duration) -> (PeerEntry, u32, Result<Vec<SocketAddr>, String>) {
    let result = match timeout(within, lookup_host((entry.host.as_str(), entry.port))).await {
        Ok(result) => result
            .map(Iterator::collect::<Vec<_>>)
            .map_err(|error| error.to_string()),
        Err(_) => Err("timed out".to_owned()),
    };

    (entry, round, result)
}

/// Marks the server ready, unless it has moved on to draining.
pub(super) fn ready(readiness: &watch::Sender<Readiness>) {
    readiness.send_if_modified(|state| {
        let starting = *state == Readiness::Starting;
        if starting {
            *state = Readiness::Ready;
        }
        starting
    });
}

/// Dials `address` for as long as the server runs and `wanted` holds, keeping a link to whichever node answers
/// there. Stops for good once the address turns out to be this server's own. `first` is sent once the first attempt
/// has ended, however it ended.
async fn dial(mesh: Arc<Mesh>, address: SocketAddr, wanted: Arc<AtomicBool>, first: oneshot::Sender<()>) {
    let timing = mesh.settings.timing.clone();
    let mut first = Some(first);
    let mut attempted = move || {
        if let Some(first) = first.take() {
            let _ = first.send(());
        }
    };
    let mut backoff = timing.backoff_min;
    let failed = |backoff: &mut Duration| {
        let wait = *backoff;
        *backoff = (*backoff * 2).min(timing.backoff_max);
        wait
    };

    // An address that drops out of DNS is left alone once its attempt or link ends...
    while wanted.load(Ordering::Relaxed) {
        let mut socket = match connect(&mesh, address).await {
            Ok(socket) => socket,
            Err(_) => {
                attempted();
                sleep(failed(&mut backoff)).await;
                continue;
            }
        };
        let handshaken = handshake::dial(&mut socket, &mesh.identity, timing.handshake_timeout).await;
        attempted();
        match handshaken {
            // This address is this server's own...
            Err(Refusal::Myself) => {
                lock(&mesh.directory).myself(address);
                mesh.reached_itself();
                return;
            }
            Err(refusal) => {
                mesh.log.record_mesh(|| Activity::HandshakeRefused {
                    address,
                    reason: refusal.to_string(),
                });
                sleep(failed(&mut backoff)).await;
            }
            Ok(peer) => {
                let warning = lock(&mesh.directory).answered(address, &peer.node, |node| mesh.is_up(node));
                if let Some(Warning::ChangingNodes { address, before, after }) = warning {
                    mesh.log
                        .record_mesh(|| Activity::AddressChangedNode { address, before, after });
                }
                // In its own task, so that stopping the dialer closes the link as stopping the server does...
                let link = Arc::clone(&mesh).link(socket, peer.node.clone(), peer.version, address);
                let settled = tokio::spawn(link).await.unwrap_or(false);
                // Another link to the same node may have settled instead; redial once it's gone...
                mesh.peers.unlinked(&peer.node).await;
                // A dialer refused again and again as a duplicate backs off as any other...
                if settled {
                    backoff = timing.backoff_min;
                } else {
                    sleep(failed(&mut backoff)).await;
                }
            }
        }
    }
}

/// Opens a WebSocket to `/_mesh` at `address`, over TLS when the server serves TLS, within the dial timeout.
async fn connect(mesh: &Mesh, address: SocketAddr) -> io::Result<PeerSocket> {
    let url = format!("{}://{address}{}/_mesh", mesh.scheme, mesh.prefix);
    let config = WebSocketConfig::default()
        .max_message_size(Some(mesh.max_message_size))
        .max_frame_size(Some(mesh.max_message_size));
    let connecting = async {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        match &mesh.tls {
            None => {
                let (socket, _) = client_async_with_config(url, stream, Some(config))
                    .await
                    .map_err(io::Error::other)?;
                Ok(PeerSocket::from_tungstenite(socket))
            }
            Some(tls) => {
                let stream = TlsConnector::from(Arc::clone(tls))
                    .connect(ServerName::IpAddress(address.ip().into()), stream)
                    .await?;
                let (socket, _) = client_async_with_config(url, stream, Some(config))
                    .await
                    .map_err(io::Error::other)?;
                Ok(PeerSocket::from_tungstenite(socket))
            }
        }
    };

    timeout(mesh.settings.timing.dial_timeout, connecting)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}

/// The TLS settings peers dial with: any certificate is accepted, since peers are dialed by IP and the internal
/// network is trusted, but the server must still prove it holds the certificate's key.
pub(super) fn tls_config() -> Arc<ClientConfig> {
    crate::tls::install_crypto_provider();
    let provider = CryptoProvider::get_default()
        .cloned()
        .expect("the crypto provider was just installed");
    let mut config = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .expect("the default crypto provider supports the default protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];

    Arc::new(config)
}

/// Accepts any certificate, checking only the handshake's signatures.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(last: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, last], 8080))
    }

    fn entry() -> PeerEntry {
        PeerEntry {
            host: "reverb.internal".into(),
            port: 8080,
        }
    }

    #[test]
    fn a_restarted_server_at_the_same_address_is_not_a_warning() {
        let mut directory = Directory::new(NodeId::random());
        let (n1, n2) = (NodeId::random(), NodeId::random());

        assert!(directory.answered(address(1), &n1, |_| true).is_none());
        // The first node is gone, as it is when a server restarts and takes a new node ID...
        assert!(directory.answered(address(1), &n2, |node| *node != n1).is_none());
    }

    #[test]
    fn two_live_nodes_behind_one_address_warn() {
        let mut directory = Directory::new(NodeId::random());
        let (n1, n2) = (NodeId::random(), NodeId::random());

        assert!(directory.answered(address(1), &n1, |_| true).is_none());
        let warning = directory.answered(address(1), &n2, |_| true);

        assert_eq!(
            warning,
            Some(Warning::ChangingNodes {
                address: address(1),
                before: n1,
                after: n2
            })
        );
    }

    #[test]
    fn an_address_that_answered_as_this_server_and_now_answers_as_another_warns() {
        let me = NodeId::random();
        let mut directory = Directory::new(me.clone());
        let other = NodeId::random();

        directory.myself(address(1));
        let warning = directory.answered(address(1), &other, |node| *node == me);

        assert_eq!(
            warning,
            Some(Warning::ChangingNodes {
                address: address(1),
                before: me,
                after: other
            })
        );
    }

    #[test]
    fn addresses_dropped_from_dns_stop_being_dialed() {
        let mut directory = Directory::new(NodeId::random());
        let (a, b, c) = (address(1), address(2), address(3));

        assert_eq!(directory.resolved(&entry(), vec![a, b]), vec![a, b]);
        let token = directory.wanted(a).expect("a is dialed");
        assert!(token.load(std::sync::atomic::Ordering::Relaxed));

        assert_eq!(directory.resolved(&entry(), vec![b, c]), vec![c]);
        assert_eq!(directory.dialing(), HashSet::from([b, c]));
        assert!(!token.load(std::sync::atomic::Ordering::Relaxed));
        assert!(directory.wanted(a).is_none());
    }

    #[test]
    fn an_address_two_entries_resolve_to_is_dialed_until_both_drop_it() {
        let mut directory = Directory::new(NodeId::random());
        let other = PeerEntry {
            host: "also.internal".into(),
            port: 8080,
        };

        assert_eq!(directory.resolved(&entry(), vec![address(1)]), vec![address(1)]);
        assert!(directory.resolved(&other, vec![address(1)]).is_empty());
        directory.resolved(&entry(), vec![]);
        assert_eq!(directory.dialing(), HashSet::from([address(1)]));
        directory.resolved(&other, vec![]);
        assert!(directory.dialing().is_empty());
    }
}
