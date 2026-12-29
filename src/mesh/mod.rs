//! The mesh: authenticated links to the other servers of a cluster, one per pair of nodes.
//!
//! A link starts as a WebSocket on `{prefix}/_mesh`, dialed by either node. After the handshake, the lower node ID
//! of the pair is the arbiter: it settles the link and sends `Settled` first if it has no settled link to the other
//! node, and refuses the link as a duplicate otherwise. The higher node sends nothing on a link until it reads
//! `Settled`, so nothing is ever sent on a link that then closes.

pub(crate) mod config;
mod dialer;
pub(crate) mod gather;
pub(crate) mod handshake;
pub(crate) mod keys;
mod link;
mod peers;
pub(crate) mod socket;
pub(crate) mod wire;

#[cfg(test)]
use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, State};
use axum::response::Response;
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::AbortHandle;

use self::config::{MeshSettings, PeerEntry};
use self::handshake::{Identity, Refusal};
pub(crate) use self::peers::Peers;
use self::socket::PeerSocket;
use self::wire::{Envelope, Question};
use crate::config::reverb::Reverb;
use crate::server::{Activity, App, Log, Readiness};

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

/// This server's part of the mesh: its identity, its dialers, and the links they and `/_mesh` make.
pub(crate) struct Mesh {
    identity: Identity,
    settings: MeshSettings,
    peers: Peers,
    apps: Vec<Arc<App>>,
    /// Where peers listen: `{ws|wss}://` and the path prefix around their addresses.
    scheme: &'static str,
    prefix: String,
    tls: Option<Arc<rustls::ClientConfig>>,
    max_message_size: usize,
    log: Log,
    /// What DNS and the handshakes say of the listed addresses.
    directory: Mutex<dialer::Directory>,
    dialers: Mutex<Vec<AbortHandle>>,
    /// How many handshakes found this server talking to itself, on either side.
    #[cfg(test)]
    myself_handshakes: Arc<std::sync::atomic::AtomicUsize>,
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
        #[cfg(test)]
        let myself_handshakes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        #[cfg(test)]
        lock(&REGISTRY).insert(
            node.clone(),
            Registered {
                peers: peers.clone(),
                myself_handshakes: Arc::clone(&myself_handshakes),
            },
        );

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

        let directory = Mutex::new(dialer::Directory::new(identity.node.clone()));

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
            directory,
            dialers: Mutex::new(Vec::new()),
            #[cfg(test)]
            myself_handshakes,
        })
    }

    pub(crate) fn node(&self) -> &NodeId {
        &self.identity.node
    }

    /// Starts resolving and dialing the listed peers. `readiness` turns `Ready` once the first dials have ended, or
    /// `ready_after` has passed, whichever comes first.
    pub(crate) fn start(self: &Arc<Self>, readiness: &Arc<watch::Sender<Readiness>>) {
        let mut dialers = lock(&self.dialers);
        let ready_after = self.settings.timing.ready_after;
        let waiting = Arc::clone(readiness);
        dialers.push(
            tokio::spawn(async move {
                tokio::time::sleep(ready_after).await;
                dialer::ready(&waiting);
            })
            .abort_handle(),
        );
        dialers.push(tokio::spawn(dialer::resolve(Arc::clone(self), Arc::clone(readiness))).abort_handle());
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
            Err(Refusal::Myself) => self.reached_itself(),
            Err(refusal) => self.log.record(|| Activity::HandshakeRefused {
                address: from,
                reason: refusal.to_string(),
            }),
        }
    }

    /// How many nodes this server has settled links with.
    pub(crate) fn connected(&self) -> usize {
        self.peers.connected()
    }

    /// Whether `node` is this server or has a settled link to it.
    fn is_up(&self, node: &NodeId) -> bool {
        *node == self.identity.node || self.peers.is_linked(node)
    }

    /// Logs an entry that didn't resolve.
    fn resolve_failed(&self, entry: &PeerEntry, reason: String) {
        self.log.record(|| Activity::ResolveFailed {
            entry: format!("{}:{}", entry.host, entry.port),
            reason,
        });
    }

    /// Notes a handshake that reached this server itself; tests count them.
    fn reached_itself(&self) {
        #[cfg(test)]
        self.myself_handshakes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Handles a message from the settled link to `from`.
    fn receive(&self, from: &NodeId, envelope: Envelope) {
        match envelope {
            Envelope::Unknown => self.ignore(from, "a message of an unknown type"),
            // A peer's message reaches this server's own connections, and is never sent on...
            Envelope::Deliver {
                app,
                channel,
                frame,
                except,
                cache,
                at,
            } => {
                if let Some(app) = self.served(from, &app, "a delivery") {
                    app.deliver_relayed(&channel, frame.into(), except.as_deref(), cache, at);
                }
            }
            Envelope::Terminate { app, user } => {
                if let Some(app) = self.served(from, &app, "a termination") {
                    app.terminate_relayed(&user);
                }
            }
            Envelope::Ask { id, question } => self.answer(from, id, &question),
            Envelope::Answer { id, reply, last } => self.peers.answered(from, id, reply, last),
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

    /// Answers `from`'s question `id` with this server's own facts, on the link it came by, in parts of about
    /// `chunk_bytes`. A question about an app this server doesn't serve goes unanswered.
    fn answer(&self, from: &NodeId, id: u64, question: &Question) {
        let (Question::Connections { app: app_id } | Question::Facts { app: app_id, .. }) = question;
        let Some(app) = self.served(from, app_id, "a question") else {
            return;
        };

        let reply = app.local_facts(question);
        for part in wire::answer_chunks(id, reply, self.settings.chunk_bytes) {
            self.peers.send_to(from, &part);
        }
    }

    /// The app `app_id`, which `from`'s message, `what`, is about; one this server doesn't serve is logged and ignored.
    fn served(&self, from: &NodeId, app_id: &str, what: &str) -> Option<&Arc<App>> {
        let app = self.apps.iter().find(|app| app.id() == app_id);
        if app.is_none() {
            self.ignore(
                from,
                &format!("{what} about the app `{app_id}`, which this server doesn't serve"),
            );
        }

        app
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

/// The test harness reads each server's [`Peers`] by its node ID.
#[cfg(test)]
static REGISTRY: std::sync::LazyLock<Mutex<HashMap<NodeId, Registered>>> = std::sync::LazyLock::new(Default::default);

/// What the test harness reads of a server.
#[cfg(test)]
struct Registered {
    peers: Peers,
    myself_handshakes: Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(test)]
pub(crate) fn peers_of(node: &NodeId) -> Option<Peers> {
    lock(&REGISTRY).get(node).map(|registered| registered.peers.clone())
}

/// How many handshakes found the server `node` talking to itself, on either side.
#[cfg(test)]
pub(crate) fn myself_handshakes(node: &NodeId) -> usize {
    lock(&REGISTRY).get(node).map_or(0, |registered| {
        registered.myself_handshakes.load(std::sync::atomic::Ordering::Relaxed)
    })
}

#[cfg(test)]
pub(crate) fn forget(node: &NodeId) {
    lock(&REGISTRY).remove(node);
}
