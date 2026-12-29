//! The mesh: authenticated links to the other servers of a cluster, one per pair of nodes.
//!
//! A link starts as a WebSocket on `{prefix}/_mesh`, dialed by either node. After the handshake, the lower node ID
//! of the pair is the arbiter: it settles the link and sends `Settled` first if it has no settled link to the other
//! node, and refuses the link as a duplicate otherwise. The higher node sends nothing on a link until it reads
//! `Settled`, so nothing is ever sent on a link that then closes.

pub(crate) mod config;
mod dialer;
pub(crate) mod handshake;
pub(crate) mod keys;
pub(crate) mod socket;
pub(crate) mod wire;

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, State};
use axum::response::Response;
use axum::routing::get;
use futures_util::{SinkExt as _, StreamExt as _};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::AbortHandle;
use tokio::time::timeout;

use self::config::MeshSettings;
use self::handshake::{Identity, Refusal};
use self::socket::{Incoming, Outgoing, PeerSink, PeerSocket, PeerStream};
use self::wire::Envelope;
use crate::config::reverb::Reverb;
use crate::server::{Activity, App, Log};

/// How long a closing link may take to send its close frame.
const CLOSE_WITHIN: Duration = Duration::from_millis(250);

/// A mesh node's identity: 32 random hex characters, new on every start.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub(crate) struct NodeId(Arc<str>);

impl NodeId {
    // Task 13's `reverb:start` draws the node ID; until then only tests do.
    #[allow(dead_code)]
    pub(crate) fn random() -> NodeId {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("the operating system's random number generator is unavailable");
        NodeId(hex::encode(bytes).into())
    }
}

impl From<String> for NodeId {
    fn from(id: String) -> NodeId {
        NodeId(id.into())
    }
}

impl From<NodeId> for String {
    fn from(id: NodeId) -> String {
        id.0.to_string()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a server needs to join the mesh: its settings and the node ID it starts with.
pub(crate) struct MeshOptions {
    pub settings: MeshSettings,
    pub node: NodeId,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Ends a link once, with the first reason given, and wakes whoever waits for it to end.
#[derive(Clone)]
struct Closer(Arc<watch::Sender<Option<String>>>);

impl Closer {
    fn new() -> Closer {
        Closer(Arc::new(watch::Sender::new(None)))
    }

    fn close(&self, reason: impl Into<String>) {
        self.0.send_if_modified(|closed| {
            let first = closed.is_none();
            if first {
                *closed = Some(reason.into());
            }
            first
        });
    }

    fn is_closed(&self) -> bool {
        self.0.borrow().is_some()
    }

    /// Resolves with the reason once the link is closed.
    async fn closed(&self) -> String {
        let mut closed = self.0.subscribe();
        let reason = closed
            .wait_for(Option::is_some)
            .await
            .expect("the closer holds its own sender");

        reason.clone().unwrap_or_default()
    }
}

/// A settled link, as the link table holds it.
struct Link {
    /// Tells this link from a later one to the same node.
    id: u64,
    queue: mpsc::Sender<Arc<str>>,
    closer: Closer,
}

impl Link {
    fn is_open(&self) -> bool {
        !self.closer.is_closed()
    }
}

/// What this node knows of another node. Task 11 adds the grace period after a link is lost.
enum NodeState {
    Linked(Link),
}

impl NodeState {
    /// The node's settled link, unless it is closing.
    fn open_link(&self) -> Option<&Link> {
        match self {
            NodeState::Linked(link) => link.is_open().then_some(link),
        }
    }
}

/// The links to other nodes, which applications send through. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Peers(Arc<PeersInner>);

struct PeersInner {
    /// The link table: the last lock in the lock order (see `server::app`). Nothing calls into an
    /// application or its channels while holding it.
    nodes: Mutex<HashMap<NodeId, NodeState>>,
    /// Set, with the table locked, once the server stops; no link settles after it.
    stopped: AtomicBool,
    next_link: AtomicU64,
    log: Log,
}

/// A link just settled: what its tasks need.
struct Settled {
    id: u64,
    closer: Closer,
    queue: mpsc::Receiver<Arc<str>>,
}

/// Why a link didn't settle.
enum Unsettled {
    Duplicate,
    Stopped,
}

impl Peers {
    pub(crate) fn new(log: Log) -> Peers {
        Peers(Arc::new(PeersInner {
            nodes: Mutex::new(HashMap::new()),
            stopped: AtomicBool::new(false),
            next_link: AtomicU64::new(0),
            log,
        }))
    }

    fn nodes(&self) -> MutexGuard<'_, HashMap<NodeId, NodeState>> {
        lock(&self.0.nodes)
    }

    /// Queues `envelope` on every settled link. A link whose queue is full closes, so no peer can stall the sender.
    // Task 10 publishes through it.
    #[allow(dead_code)]
    pub(crate) fn send_all(&self, envelope: &Envelope) {
        let text = wire::encode(envelope);
        for (node, state) in self.nodes().iter() {
            let Some(link) = state.open_link() else {
                continue;
            };
            if let Err(mpsc::error::TrySendError::Full(_)) = link.queue.try_send(Arc::clone(&text)) {
                link.closer.close("queue overflow");
                self.0.log.record(|| Activity::PeerOverflow { node: node.clone() });
            }
        }
    }

    /// How many nodes this node has a settled link with.
    // Task 8's `/ready` reports it; until then only tests read it.
    #[allow(dead_code)]
    pub(crate) fn connected(&self) -> usize {
        self.nodes()
            .values()
            .filter(|state| state.open_link().is_some())
            .count()
    }

    /// Settles a new link to `node`. As the arbiter, only when there's no settled link to it, and with `Settled`
    /// queued first; otherwise the arbiter has settled this link, so it replaces any older one.
    fn settle(&self, node: &NodeId, arbiter: bool, capacity: usize) -> Result<Settled, Unsettled> {
        let mut nodes = self.nodes();
        if self.0.stopped.load(Ordering::Relaxed) {
            return Err(Unsettled::Stopped);
        }
        let existing = nodes.get(node).and_then(NodeState::open_link);
        if arbiter && existing.is_some() {
            return Err(Unsettled::Duplicate);
        }
        if let Some(existing) = existing {
            existing.closer.close("replaced by a newer link");
        }

        let (queue, receiver) = mpsc::channel(capacity);
        if arbiter {
            let _ = queue.try_send(wire::encode(&Envelope::Settled));
        }
        let link = Link {
            id: self.0.next_link.fetch_add(1, Ordering::Relaxed),
            queue,
            closer: Closer::new(),
        };
        let settled = Settled {
            id: link.id,
            closer: link.closer.clone(),
            queue: receiver,
        };
        nodes.insert(node.clone(), NodeState::Linked(link));

        Ok(settled)
    }

    /// Forgets the link `id` to `node`, unless a newer link has replaced it.
    fn remove(&self, node: &NodeId, id: u64) {
        let mut nodes = self.nodes();
        if let Some(NodeState::Linked(link)) = nodes.get(node)
            && link.id == id
        {
            nodes.remove(node);
        }
    }

    /// Resolves once this node has no open link to `node`.
    async fn unlinked(&self, node: &NodeId) {
        loop {
            let closer = self
                .nodes()
                .get(node)
                .and_then(NodeState::open_link)
                .map(|link| link.closer.clone());
            match closer {
                Some(closer) => {
                    closer.closed().await;
                }
                None => return,
            }
        }
    }

    /// Closes every link, and settles no more.
    fn stop(&self) {
        let nodes = self.nodes();
        self.0.stopped.store(true, Ordering::Relaxed);
        for state in nodes.values() {
            if let Some(link) = state.open_link() {
                link.closer.close("shutting down");
            }
        }
    }
}

/// This server's part of the mesh: its identity, its dialers, and the links they and `/_mesh` make.
pub(crate) struct Mesh {
    identity: Identity,
    settings: MeshSettings,
    peers: Peers,
    // Tasks 9 to 11 hand peers' messages to the applications.
    #[allow(dead_code)]
    apps: Vec<Arc<App>>,
    /// Where peers listen: `{ws|wss}://` and the path prefix around their addresses.
    scheme: &'static str,
    prefix: String,
    tls: Option<Arc<rustls::ClientConfig>>,
    max_message_size: usize,
    log: Log,
    dialers: Mutex<Vec<AbortHandle>>,
}

impl Mesh {
    pub(crate) fn new(
        settings: MeshSettings,
        node: NodeId,
        peers: Peers,
        apps: Vec<Arc<App>>,
        reverb: &Reverb,
        log: Log,
    ) -> Arc<Self> {
        #[cfg(test)]
        lock(&REGISTRY).insert(node.clone(), peers.clone());

        let identity = Identity {
            node,
            apps: keys::apps_fingerprint(reverb.apps.iter().map(|app| app.id.as_str())),
            keys: settings.keys.clone(),
            protocol: wire::PROTOCOL,
        };
        let prefix = match reverb.path.trim_matches('/') {
            "" => String::new(),
            path => format!("/{path}"),
        };

        Arc::new(Mesh {
            identity,
            settings,
            peers,
            apps,
            scheme: if reverb.tls.is_some() { "wss" } else { "ws" },
            prefix,
            tls: reverb.tls.as_ref().map(|_| dialer::tls_config()),
            max_message_size: wire::max_message_size(reverb),
            log,
            dialers: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn node(&self) -> &NodeId {
        &self.identity.node
    }

    /// Starts dialing every listed peer.
    pub(crate) fn start(self: &Arc<Self>) {
        let mut dialers = lock(&self.dialers);
        for entry in &self.settings.peers {
            let task = tokio::spawn(dialer::dial(Arc::clone(self), entry.clone()));
            dialers.push(task.abort_handle());
        }
    }

    /// Stops dialing and closes every link.
    pub(crate) fn stop(&self) {
        for dialer in lock(&self.dialers).drain(..) {
            dialer.abort();
        }
        self.peers.stop();
    }

    /// Links with the peer that dialed `/_mesh` from `from`, if it passes the handshake, listed or not.
    pub(crate) async fn accept(self: Arc<Self>, mut socket: PeerSocket, from: SocketAddr) {
        match handshake::accept(&mut socket, &self.identity, self.settings.timing.handshake_timeout).await {
            Ok(peer) => {
                self.link(socket, peer.node, from).await;
            }
            // A dialer that reached itself stops dialing this address; nothing went wrong.
            Err(Refusal::Myself) => {}
            Err(refusal) => self.log.record(|| Activity::HandshakeRefused {
                address: from,
                reason: refusal.to_string(),
            }),
        }
    }

    /// Settles the link to `peer` and runs it until it closes. Returns whether it settled.
    async fn link(self: Arc<Self>, socket: PeerSocket, peer: NodeId, address: SocketAddr) -> bool {
        let (mut sink, mut stream) = socket.split();
        let capacity = self.settings.queue_capacity;
        let arbiter = *self.node() < peer;
        let settled = if arbiter {
            self.peers.settle(&peer, true, capacity)
        } else {
            match timeout(self.settings.timing.handshake_timeout, reads_settled(&mut stream)).await {
                Ok(true) => self.peers.settle(&peer, false, capacity),
                // A close before `Settled` is the arbiter's choice of another link.
                _ => return false,
            }
        };
        let link = match settled {
            Ok(settled) => settled,
            Err(unsettled) => {
                if arbiter {
                    let reason = match unsettled {
                        Unsettled::Duplicate => "duplicate",
                        Unsettled::Stopped => "shutting down",
                    };
                    let refuse = wire::encode(&Envelope::Refuse { reason: reason.into() });
                    let _ = timeout(CLOSE_WITHIN, async {
                        sink.send(Outgoing::Text(refuse)).await?;
                        sink.send(Outgoing::Close).await
                    })
                    .await;
                }
                return false;
            }
        };

        self.log.record(|| Activity::PeerConnected {
            node: peer.clone(),
            address,
        });
        let writer = tokio::spawn(write(
            sink,
            link.queue,
            link.closer.clone(),
            self.settings.timing.ping_every,
        ));
        let reason = self.read(&peer, stream, &link.closer).await;
        self.peers.remove(&peer, link.id);
        self.log.record(|| Activity::PeerLost {
            node: peer.clone(),
            reason,
        });
        let _ = writer.await;

        true
    }

    /// Reads the link until it closes, for whatever reason, and returns the reason.
    async fn read(&self, peer: &NodeId, mut stream: PeerStream, closer: &Closer) -> String {
        let liveness = self.settings.timing.liveness_timeout;
        let closed = closer.closed();
        tokio::pin!(closed);
        loop {
            tokio::select! {
                biased;
                reason = &mut closed => return reason,
                // Any frame, pings included, shows the peer is alive...
                next = timeout(liveness, stream.next()) => match next {
                    Err(_) => closer.close("missed pings"),
                    Ok(None | Some(Ok(Incoming::Close))) => closer.close("closed by peer"),
                    Ok(Some(Err(error))) => closer.close(error.to_string()),
                    Ok(Some(Ok(Incoming::Ping | Incoming::Pong))) => {}
                    Ok(Some(Ok(Incoming::Text(text)))) => match wire::decode(&text) {
                        Ok(envelope) => self.receive(peer, envelope),
                        // A newer kind of a known message: ignored, as unknown types are...
                        Err(_) => self.ignore(peer, "an undecodable message"),
                    },
                },
            }
        }
    }

    /// Handles a message from the settled link to `from`.
    fn receive(&self, from: &NodeId, envelope: Envelope) {
        match envelope {
            Envelope::Unknown => self.ignore(from, "a message of an unknown type"),
            // Task 10 delivers frames to local subscribers and terminates users' connections.
            Envelope::Deliver { .. } | Envelope::Terminate { .. } => {}
            // Task 9 answers questions and hands answers to whoever asked.
            Envelope::Ask { .. } | Envelope::Answer { .. } => {}
            // Task 11 keeps other nodes' presence members, and their grace periods.
            Envelope::Joined { .. } | Envelope::Left { .. } | Envelope::Snapshot { .. } | Envelope::Bye => {}
            // The handshake's and settling's messages have no place on a settled link.
            Envelope::Hello { .. }
            | Envelope::Challenge { .. }
            | Envelope::Prove { .. }
            | Envelope::Proven { .. }
            | Envelope::Settled
            | Envelope::Refuse { .. } => self.ignore(from, "a handshake message on a settled link"),
        }
    }

    fn ignore(&self, from: &NodeId, what: &str) {
        self.log.record(|| Activity::PeerIgnored {
            node: from.clone(),
            what: what.to_owned(),
        });
    }

    /// The routes peers dial, to put under the server's path prefix outside the application's middleware.
    pub(crate) fn routes(self: &Arc<Self>) -> Router {
        Router::new().route("/_mesh", get(upgrade)).with_state(Arc::clone(self))
    }
}

/// `GET {prefix}/_mesh`: upgrades a peer's request to a WebSocket and links with it.
async fn upgrade(
    State(mesh): State<Arc<Mesh>>,
    ConnectInfo(from): ConnectInfo<SocketAddr>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let size = mesh.max_message_size;
    upgrade
        .max_message_size(size)
        .max_frame_size(size)
        .on_upgrade(move |socket| mesh.accept(PeerSocket::from_axum(socket), from))
}

/// Whether the link's first message is `Settled`, skipping pings.
async fn reads_settled(stream: &mut PeerStream) -> bool {
    loop {
        match stream.next().await {
            Some(Ok(Incoming::Ping | Incoming::Pong)) => {}
            Some(Ok(Incoming::Text(text))) => return matches!(wire::decode(&text), Ok(Envelope::Settled)),
            _ => return false,
        }
    }
}

/// Writes the link's queue in order, and a ping every `ping_every`, until the link closes.
async fn write(mut sink: PeerSink, mut queue: mpsc::Receiver<Arc<str>>, closer: Closer, ping_every: Duration) {
    let closed = closer.closed();
    tokio::pin!(closed);
    let mut ping = tokio::time::interval(ping_every);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let outgoing = tokio::select! {
            biased;
            _ = &mut closed => break,
            text = queue.recv() => match text {
                Some(text) => Outgoing::Text(text),
                None => break,
            },
            _ = ping.tick() => Outgoing::Ping,
        };
        // A peer that stops reading mustn't keep the link from closing...
        let sent = tokio::select! {
            biased;
            _ = &mut closed => break,
            sent = sink.send(outgoing) => sent,
        };
        if let Err(error) = sent {
            closer.close(format!("write failed: {error}"));
            break;
        }
    }
    let _ = timeout(CLOSE_WITHIN, sink.send(Outgoing::Close)).await;
}

/// The test harness reads each server's [`Peers`] by its node ID.
#[cfg(test)]
static REGISTRY: std::sync::LazyLock<Mutex<HashMap<NodeId, Peers>>> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) fn peers_of(node: &NodeId) -> Option<Peers> {
    lock(&REGISTRY).get(node).cloned()
}

#[cfg(test)]
pub(crate) fn forget(node: &NodeId) {
    lock(&REGISTRY).remove(node);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_full_queue_closes_its_link_and_is_logged() {
        let (log, mut activities) = Log::new();
        let peers = Peers::new(log);
        let node = NodeId::random();
        // `Settled` fills a queue of one...
        let Ok(settled) = peers.settle(&node, true, 1) else {
            panic!("the first link settles");
        };
        assert_eq!(peers.connected(), 1);

        peers.send_all(&Envelope::Bye);

        assert!(settled.closer.is_closed());
        assert_eq!(settled.closer.closed().await, "queue overflow");
        assert_eq!(peers.connected(), 0);
        assert!(matches!(activities.try_recv(), Ok(Activity::PeerOverflow { node: overflowed }) if overflowed == node));
    }

    #[tokio::test]
    async fn the_arbiter_settles_one_link_per_node() {
        let peers = Peers::new(Log::default());
        let node = NodeId::random();
        let Ok(first) = peers.settle(&node, true, 8) else {
            panic!("the first link settles");
        };
        assert!(matches!(peers.settle(&node, true, 8), Err(Unsettled::Duplicate)));

        // The other node settles whatever the arbiter settled, closing the link it replaces...
        let Ok(second) = peers.settle(&node, false, 8) else {
            panic!("a link the arbiter settled settles");
        };
        assert_eq!(first.closer.closed().await, "replaced by a newer link");
        peers.remove(&node, first.id);
        assert_eq!(peers.connected(), 1);
        peers.remove(&node, second.id);
        assert_eq!(peers.connected(), 0);

        peers.stop();
        assert!(matches!(peers.settle(&node, true, 8), Err(Unsettled::Stopped)));
    }
}
