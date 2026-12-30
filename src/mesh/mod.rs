//! The mesh: authenticated links to the other servers of a cluster, one per pair of nodes.
//!
//! A link starts as a WebSocket on `{prefix}/_mesh`, dialed by either node. After the handshake, the lower node ID
//! of the pair is the arbiter: it settles the link and sends `Settled` first if it has no settled link to the other
//! node, and refuses the link as a duplicate otherwise. The higher node sends nothing on a link until it reads
//! `Settled`, so nothing is ever sent on a link that then closes. `Settled` carries the order in which the arbiter
//! settled its links to the node, so a link the higher node reads `Settled` on late never replaces a later one.
//!
//! Presence: each side queues a snapshot of its presence members on a link as it settles, then sends deltas. A
//! link's end starts the crash grace, and `Bye` the shorter bye grace; at the end of either, unless the node has
//! settled a link again, its members are forgotten.
//!
//! Shutdown: a stopping server says `Bye` on every link and settles no more links, then, once its connections have
//! closed and their members' `Left` deltas are queued, lets each link write its queue and close. Its peers settle no
//! new link with it either, until its bye grace ends: a dial it began before it stopped may still finish its
//! handshake, and the link would end the grace.

pub(crate) mod config;
mod dialer;
pub(crate) mod gather;
pub(crate) mod handshake;
pub(crate) mod keys;
mod link;
mod peers;
pub(crate) mod socket;
pub(crate) mod wire;

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::{Instant, timeout_at};

use self::config::{MeshSettings, PeerEntry};
use self::handshake::{Identity, Refusal};
#[cfg(test)]
pub(crate) use self::peers::HeldLink;
pub(crate) use self::peers::Peers;
use self::socket::PeerSocket;
use self::wire::{Envelope, Member, Question};
use crate::config::reverb::Reverb;
use crate::server::{Activity, App, Log, Readiness};

/// A mesh node's identity: 32 random hex characters, new on every start.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub(crate) struct NodeId(Arc<str>);

impl NodeId {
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
    /// This mesh, for the timers it starts.
    me: Weak<Mesh>,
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
    /// Each link holds a receiver while it runs, so [`Mesh::close`] can wait for them all to end.
    running: watch::Sender<()>,
    /// Held while applying what a peer says of its presence members, or forgetting them, so a grace that ends and a
    /// link that settles again apply in order. See the lock order in `server::app`.
    applying: Mutex<Snapshots>,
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

        Arc::new_cyclic(|me| {
            #[cfg(test)]
            let myself_handshakes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            #[cfg(test)]
            lock(&REGISTRY).insert(
                identity.node.clone(),
                Registered {
                    mesh: me.clone(),
                    myself_handshakes: Arc::clone(&myself_handshakes),
                },
            );

            Mesh {
                me: me.clone(),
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
                running: watch::Sender::new(()),
                applying: Mutex::default(),
                #[cfg(test)]
                myself_handshakes,
            }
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

    /// Begins a clean shutdown: stops dialing, settles no more links, and queues `Bye` on every link, so that peers
    /// keep this server's members only for the bye grace, long enough for its clients to reconnect elsewhere.
    pub(crate) fn bye(&self) {
        for dialer in lock(&self.dialers).drain(..) {
            dialer.abort();
        }
        self.peers.say_bye();
    }

    /// Lets every link write what is queued on it and close, waiting up to `within` for them to end; links still open
    /// then are closed at once.
    pub(crate) async fn close(&self, within: Duration) {
        let deadline = Instant::now() + within;
        let closers = self.peers.finish();
        let _ = timeout_at(deadline, self.running.closed()).await;
        for closer in closers {
            closer.close("shutting down");
        }
    }

    /// Links with the peer that dialed `/_mesh` from `from`, if it passes the handshake, listed or not.
    pub(crate) async fn accept(self: Arc<Self>, mut socket: PeerSocket, from: SocketAddr) {
        match handshake::accept(&mut socket, &self.identity, self.settings.timing.handshake_timeout).await {
            Ok(peer) => {
                self.link(socket, peer.node, peer.version, from).await;
            }
            // A dialer that reached itself stops dialing this address; nothing went wrong.
            Err(Refusal::Myself) => self.reached_itself(),
            Err(refusal) => self.log.record_mesh(|| Activity::HandshakeRefused {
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
        self.log.record_mesh(|| Activity::ResolveFailed {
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

    /// Handles a message from `from`'s settled link `link`.
    fn receive(&self, from: &NodeId, link: u64, envelope: Envelope) {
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
            Envelope::Ask { id, question } => self.answer(from, link, id, &question),
            Envelope::Answer { id, reply, last } => self.peers.answered(from, link, id, reply, last),
            Envelope::Joined { app, channel, member } => {
                if let Some(app) = self.served(from, &app, "a member joining") {
                    self.apply(from, link, |_| app.remote_joined(from, &channel, member));
                }
            }
            Envelope::Left { app, channel, user_id } => {
                if let Some(app) = self.served(from, &app, "a member leaving") {
                    // A node that said `Bye` is shutting down: its members stay until the bye grace ends, so that
                    // users who reconnect to another server never leave...
                    self.apply(from, link, |_| {
                        if !self.peers.said_bye(from, link) {
                            app.remote_left(from, &channel, &user_id);
                        }
                    });
                }
            }
            Envelope::Snapshot { app, channels, last } => {
                if let Some(app) = self.served(from, &app, "a presence snapshot") {
                    self.apply(from, link, |snapshots| {
                        let key = (from.clone(), app.id().to_owned());
                        let partial = snapshots.0.entry(key.clone()).or_default();
                        // Parts from an earlier link are left behind...
                        if partial.link != link {
                            *partial = Partial {
                                link,
                                channels: HashMap::new(),
                            };
                        }
                        for part in channels {
                            partial.channels.entry(part.channel).or_default().extend(part.members);
                        }
                        if last && let Some(partial) = snapshots.0.remove(&key) {
                            app.remote_snapshot(from, partial.channels);
                        }
                    });
                }
            }
            Envelope::Bye => {
                if self.peers.bye(from, link) {
                    self.start_grace(from.clone(), link, self.settings.timing.bye_grace);
                }
            }
            // The handshake's and settling's messages have no place on a settled link.
            Envelope::Hello { .. }
            | Envelope::Challenge { .. }
            | Envelope::Prove { .. }
            | Envelope::Proven { .. }
            | Envelope::Settled { .. }
            | Envelope::Refuse { .. } => self.ignore(from, "a handshake message on a settled link"),
        }
    }

    /// Answers `from`'s question `id` with this server's own facts, on the link `link` it came by, in parts of about
    /// `chunk_bytes`. A question about an app this server doesn't serve, or whose link has ended, goes unanswered. A
    /// question of a kind this server doesn't know is answered empty, so the asker doesn't wait for its timeout.
    fn answer(&self, from: &NodeId, link: u64, id: u64, question: &Question) {
        let app_id = match question {
            Question::Connections { app } | Question::Facts { app, .. } => app,
            Question::Unknown => {
                self.ignore(from, "a question of an unknown kind");
                let empty = Envelope::Answer {
                    id,
                    reply: wire::Reply::Unknown,
                    last: true,
                };
                self.peers.send_on(from, link, &empty);
                return;
            }
        };
        let Some(app) = self.served(from, app_id, "a question") else {
            return;
        };

        let reply = app.local_facts(question);
        for part in wire::answer_chunks(id, reply, self.settings.chunk_bytes) {
            self.peers.send_on(from, link, &part);
        }
    }

    /// Runs `apply` on what `from` says of its presence members on the link `link`, unless another link has settled
    /// since: then the newer link's snapshot holds, and what the older one says is stale.
    fn apply(&self, from: &NodeId, link: u64, apply: impl FnOnce(&mut Snapshots)) {
        let mut snapshots = lock(&self.applying);
        if self.peers.is_current(from, link) {
            apply(&mut snapshots);
        }
    }

    /// Forgets `node`'s presence members after `grace`, which its link `link` ending or saying `Bye` started, unless a
    /// link to the node settles first.
    fn start_grace(&self, node: NodeId, link: u64, grace: Duration) {
        let mesh = self.me.clone();
        tokio::spawn(async move {
            tokio::time::sleep(grace).await;
            if let Some(mesh) = mesh.upgrade() {
                mesh.expire(&node, link);
            }
        });
    }

    /// Ends the grace that the link `link` to `node` started, forgetting the node's members unless a link has settled
    /// since. A link that settles later applies its snapshot after this.
    fn expire(&self, node: &NodeId, link: u64) {
        let mut snapshots = lock(&self.applying);
        if !self.peers.expire(node, link) {
            return;
        }
        snapshots.0.retain(|(from, _), _| from != node);
        for app in &self.apps {
            app.forget_node(node);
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
        self.log.record_mesh(|| Activity::PeerIgnored {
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
    // A server shutting down links with no one: the link would end the bye grace it started on the peer...
    if mesh.peers.is_stopped() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let size = mesh.max_message_size;
    upgrade
        .max_message_size(size)
        .max_frame_size(size)
        .on_upgrade(move |socket| mesh.accept(PeerSocket::from_axum(socket), from))
}

/// The presence snapshots coming in parts, by node and app.
#[derive(Default)]
struct Snapshots(HashMap<(NodeId, String), Partial>);

/// A presence snapshot coming in parts: the link it comes on, and each channel's members so far.
#[derive(Default)]
struct Partial {
    link: u64,
    channels: HashMap<String, Vec<Member>>,
}

/// The test harness reads each server's mesh by its node ID.
#[cfg(test)]
static REGISTRY: std::sync::LazyLock<Mutex<HashMap<NodeId, Registered>>> = std::sync::LazyLock::new(Default::default);

/// What the test harness reads of a server.
#[cfg(test)]
struct Registered {
    mesh: Weak<Mesh>,
    myself_handshakes: Arc<std::sync::atomic::AtomicUsize>,
}

/// The mesh of the server `node`, while it runs.
#[cfg(test)]
pub(crate) fn mesh_of(node: &NodeId) -> Option<Arc<Mesh>> {
    lock(&REGISTRY)
        .get(node)
        .and_then(|registered| registered.mesh.upgrade())
}

#[cfg(test)]
pub(crate) fn peers_of(node: &NodeId) -> Option<Peers> {
    mesh_of(node).map(|mesh| mesh.peers.clone())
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

#[cfg(test)]
impl Mesh {
    /// Closes the link to `node` without stopping either server, and settles no new one with it until the returned
    /// guard drops.
    pub(crate) fn drop_link(&self, node: &NodeId) -> peers::HeldLink {
        self.peers.hold(node)
    }

    /// Stops dialing and ends every link at once, as a crash would, so that nothing the server does as it goes, such as
    /// its members leaving as their connections drop, reaches its peers.
    pub(crate) fn cut(&self) {
        for dialer in lock(&self.dialers).drain(..) {
            dialer.abort();
        }
        self.peers.cut();
    }
}
