//! The forked Reverb server of reverb-mesh, which speaks the Pusher protocol that Laravel Echo
//! and `pusher-js` connect with.
//!
//! The server keeps its connections and channels in memory, in one process. Browsers connect to
//! `/app/{key}`, and applications publish events through the signed HTTP API under
//! `/apps/{id}`, as they do with any Reverb server.

mod api;
mod app;
mod channel;
// Mesh addition: servers linked as a mesh, in one process.
#[cfg(test)]
mod cluster_tests;
mod commands;
mod connection;
mod frame;
mod message;
// Mesh addition: other nodes' presence members.
mod presence;
mod shards;
#[cfg(test)]
mod tests;
mod tls;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::serve::ListenerExt as _;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

pub(crate) use self::app::App;
use self::channel::SocketId;
pub use self::commands::register;
use self::connection::Writers;
use self::frame::PusherError;
use crate::config::reverb::Reverb;
use crate::mesh::{Mesh, MeshOptions, NodeId, Peers};

/// How long connections may take to close once the server stops.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// How many activity lines may wait to be printed before the server drops new ones.
const LOG_CAPACITY: usize = 1024;

pub(crate) use laravel_reverb::reverb::{Front, front};

/// State that every request and connection shares.
struct Shared {
    apps: Vec<Arc<App>>,
    /// Mesh addition: this server's links to its peers, when scaling is on.
    mesh: Option<Arc<Mesh>>,
    /// Mesh addition: whether `/ready` answers 200. [`drain`] sends `Draining` through it when a clean shutdown
    /// begins; the mesh only ever moves it from `Starting` to `Ready`.
    readiness: Arc<watch::Sender<Readiness>>,
    /// Becomes `true` when the server stops, which closes every connection.
    shutdown: watch::Sender<bool>,
    /// The turns connections take to write while a broadcast reaches many of them.
    writers: Arc<Writers>,
}

/// Mesh addition: whether the server takes new connections, as `/ready` tells a load balancer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Readiness {
    /// Waiting for the first round of peer dials.
    Starting,
    Ready,
    /// A clean shutdown has begun: `/ready` answers 503, and browsers can't connect.
    Draining,
}

/// The server's [`Writers`]. Connections take turns once nearly every CPU is busy writing, which
/// leaves the CPUs that aren't writing to reading connections and publishing.
fn writers() -> Writers {
    let cpus = std::thread::available_parallelism().map_or(4, usize::from);

    Writers::new((cpus / 2).max(2), (cpus * 3 / 4).max(2))
}

impl Shared {
    fn app_by_key(&self, key: &str) -> Option<Arc<App>> {
        self.apps.iter().find(|app| app.settings.key == key).cloned()
    }

    fn app_by_id(&self, id: &str) -> Option<Arc<App>> {
        self.apps.iter().find(|app| app.settings.id == id).cloned()
    }
}

/// Serves `settings`' applications on `listener`, over TLS when `tls` is set, until `stop`
/// completes, then closes every connection.
///
/// Mesh addition: with `mesh`, the server also links with its peers. Once `stop` completes, the server drains, as
/// [`drain`] describes, before the HTTP server stops listening.
async fn serve(
    listener: TcpListener,
    settings: &Reverb,
    front: &Front,
    tls: Option<Arc<rustls::ServerConfig>>,
    log: Log,
    mesh: Option<MeshOptions>,
    stop: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    // Mesh addition: the links exist before the applications, which send through them...
    let peers = mesh.as_ref().map(|_| Peers::new(log.clone()));
    let ask_timeout = mesh
        .as_ref()
        .map_or(Duration::ZERO, |options| options.settings.timing.ask_timeout);
    let apps: Vec<Arc<App>> = settings
        .apps
        .iter()
        .map(|app| {
            let app = App::new(app.clone(), log.clone());
            Arc::new(match &peers {
                Some(peers) => app.with_peers(peers.clone(), ask_timeout),
                None => app,
            })
        })
        .collect();
    let mesh = mesh.zip(peers).map(|(options, peers)| {
        Mesh::new(
            options.settings,
            options.node,
            peers,
            apps.clone(),
            settings,
            log.clone(),
        )
    });
    // Without scaling there are no peers to wait for...
    let readiness = Arc::new(watch::Sender::new(match mesh {
        Some(_) => Readiness::Starting,
        None => Readiness::Ready,
    }));
    let shared = Arc::new(Shared {
        apps,
        mesh,
        readiness,
        shutdown: watch::Sender::new(false),
        writers: Arc::new(writers()),
    });
    let closing = Arc::clone(&shared);
    let router = router(Arc::clone(&shared), settings, front).into_make_service_with_connect_info::<SocketAddr>();
    if let Some(mesh) = &shared.mesh {
        mesh.start(&shared.readiness);
    }
    let stopped = async move {
        stop.await;
        // Mesh addition...
        drain(&closing).await;
    };

    let served = match tls {
        None => {
            // Send each message as soon as it's written, rather than wait to fill a packet...
            let listener = listener.tap_io(|stream| {
                let _ = stream.set_nodelay(true);
            });
            axum::serve(listener, router).with_graceful_shutdown(stopped).await
        }
        // Mesh addition: a listener that fails is a failed server, which drains below...
        Some(config) => match tls::TlsListener::new(listener, config) {
            Ok(listener) => {
                // Axum reads the client's address, for `request.ip()` in middleware, only through a tapped listener...
                let listener = listener.tap_io(|_| {});
                axum::serve(listener, router).with_graceful_shutdown(stopped).await
            }
            Err(error) => Err(error),
        },
    };

    // Mesh addition: a server whose HTTP server failed still closes its connections and its links, and stops dialing...
    if served.is_err() {
        drain(&shared).await;
    }

    served
}

/// Mesh addition: stops the server cleanly, while it still listens, so a rolling restart doesn't make presence
/// members flicker.
///
/// In order: the mesh says `Bye` and settles no more links, so peers keep this server's members for the bye grace;
/// `/ready` answers 503 and browsers can't connect, so the load balancer sends them elsewhere; each connection is told
/// to reconnect at once and closed, which queues its members' `Left` deltas; then the links write their queues and
/// close. The mesh stops first, so `/_mesh` refuses peers by the time `/ready` says the server drains. Without scaling,
/// only the second and third steps apply, which still differs from upstream, as agreed: the server answers 503 while it
/// drains, sends the 4200 error before each close, and keeps listening for up to `CLOSE_TIMEOUT` while connections close.
async fn drain(shared: &Shared) {
    if let Some(mesh) = &shared.mesh {
        mesh.bye();
    }
    shared.readiness.send_replace(Readiness::Draining);
    shared.shutdown.send_replace(true);
    // Upgraded connections outlive the HTTP server, so wait for them to send their close frames...
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, shared.shutdown.closed()).await;
    if let Some(mesh) = &shared.mesh {
        mesh.close(CLOSE_TIMEOUT).await;
    }
}

/// The server's routes, behind whatever the application puts in front of them.
fn router(shared: Arc<Shared>, settings: &Reverb, front: &Front) -> Router {
    // Mesh addition...
    let mesh = shared.mesh.as_ref().map(Mesh::routes);
    let routes = Router::new()
        .route("/app/{key}", get(connection::upgrade))
        .route("/apps/{app}/events", post(api::events))
        .route("/apps/{app}/batch_events", post(api::batch_events))
        .route("/apps/{app}/connections", get(api::connections))
        .route("/apps/{app}/channels", get(api::channels))
        .route("/apps/{app}/channels/{channel}", get(api::channel))
        .route("/apps/{app}/channels/{channel}/users", get(api::channel_users))
        .route(
            "/apps/{app}/users/{user}/terminate_connections",
            post(api::terminate_user),
        )
        .route("/up", get(api::health))
        // Mesh addition: what a load balancer health-checks...
        .route("/ready", get(api::ready))
        .layer(DefaultBodyLimit::max(settings.max_request_size))
        .with_state(shared);

    let prefixed = |routes: Router| match settings.path.trim_matches('/') {
        "" => routes,
        path => Router::new().nest(&format!("/{path}"), routes),
    };

    // Mesh addition: peers link under the same prefix, outside the application's middleware...
    match mesh {
        Some(mesh) => front.wrap(prefixed(routes)).merge(prefixed(mesh)),
        None => front.wrap(prefixed(routes)),
    }
}

/// Where the server reports what happens on its connections, when `--debug` asks for it.
#[derive(Clone, Default)]
pub(crate) struct Log {
    sender: Option<mpsc::Sender<Activity>>,
    // Mesh addition: whether the clients' activities are recorded, or only the mesh's.
    clients: bool,
}

impl Log {
    pub(crate) fn new() -> (Self, mpsc::Receiver<Activity>) {
        let (sender, receiver) = mpsc::channel(LOG_CAPACITY);

        (
            Self {
                sender: Some(sender),
                clients: true,
            },
            receiver,
        )
    }

    /// Mesh addition: a log of the mesh's activities only, as scaling without `--debug` prints them. The clients'
    /// activities are never built, nor take room the mesh's need.
    pub(crate) fn without_clients() -> (Self, mpsc::Receiver<Activity>) {
        let (log, receiver) = Self::new();

        (Self { clients: false, ..log }, receiver)
    }

    /// Records the activity `describe` returns, which runs only when the log is on.
    pub(crate) fn record(&self, describe: impl FnOnce() -> Activity) {
        if let Some(sender) = &self.sender
            && self.clients
        {
            let activity = describe();
            debug_assert!(activity.is_client(), "{activity:?} is recorded with `record_mesh`");
            let _ = sender.try_send(activity);
        }
    }

    /// Mesh addition: records the mesh's activity `describe` returns, which runs only when the log is on.
    pub(crate) fn record_mesh(&self, describe: impl FnOnce() -> Activity) {
        if let Some(sender) = &self.sender {
            let activity = describe();
            debug_assert!(!activity.is_client(), "{activity:?} is recorded with `record`");
            let _ = sender.try_send(activity);
        }
    }
}

/// Something that happened on the server.
#[derive(Debug)]
pub(crate) enum Activity {
    Opened {
        socket: SocketId,
    },
    Closed {
        socket: SocketId,
    },
    Subscribed {
        socket: SocketId,
        channel: String,
    },
    Unsubscribed {
        socket: SocketId,
        channel: String,
    },
    Whispered {
        socket: SocketId,
        event: String,
        channel: String,
        recipients: usize,
    },
    Published {
        event: String,
        channel: String,
        recipients: usize,
    },
    Failed {
        socket: SocketId,
        error: PusherError,
    },
    // Mesh addition: the links between servers...
    PeerConnected {
        node: NodeId,
        address: SocketAddr,
        /// The protocol version the link speaks.
        version: u32,
    },
    PeerLost {
        node: NodeId,
        reason: String,
    },
    HandshakeRefused {
        address: SocketAddr,
        reason: String,
    },
    PeerOverflow {
        node: NodeId,
    },
    /// A message the server doesn't know, or naming an application it doesn't serve.
    PeerIgnored {
        node: NodeId,
        what: String,
    },
    /// A listed name that didn't resolve, or resolved to nothing.
    ResolveFailed {
        entry: String,
        reason: String,
    },
    /// An address answered as another node while the node that answered there before is still up.
    AddressChangedNode {
        address: SocketAddr,
        before: NodeId,
        after: NodeId,
    },
}

impl Activity {
    // Mesh addition: whether the activity happened on a client's connection, which prints only
    // with `--debug`. Every activity says, so a new one must choose.
    fn is_client(&self) -> bool {
        match self {
            Self::Opened { .. }
            | Self::Closed { .. }
            | Self::Subscribed { .. }
            | Self::Unsubscribed { .. }
            | Self::Whispered { .. }
            | Self::Published { .. }
            | Self::Failed { .. } => true,
            Self::PeerConnected { .. }
            | Self::PeerLost { .. }
            | Self::HandshakeRefused { .. }
            | Self::PeerOverflow { .. }
            | Self::PeerIgnored { .. }
            | Self::ResolveFailed { .. }
            | Self::AddressChangedNode { .. } => false,
        }
    }

    /// Whether the activity is printed as a warning.
    fn is_failure(&self) -> bool {
        matches!(
            self,
            Self::Failed { .. }
                // Mesh addition...
                | Self::HandshakeRefused { .. }
                | Self::PeerOverflow { .. }
                | Self::PeerIgnored { .. }
                | Self::ResolveFailed { .. }
                | Self::AddressChangedNode { .. }
        )
    }
}

impl std::fmt::Display for Activity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let connections = |count: usize| match count {
            1 => "1 connection".to_owned(),
            count => format!("{count} connections"),
        };

        match self {
            Self::Opened { socket } => write!(f, "Connection `{socket}` opened."),
            Self::Closed { socket } => write!(f, "Connection `{socket}` closed."),
            Self::Subscribed { socket, channel } => write!(f, "Connection `{socket}` subscribed to `{channel}`."),
            Self::Unsubscribed { socket, channel } => {
                write!(f, "Connection `{socket}` unsubscribed from `{channel}`.")
            }
            Self::Whispered {
                socket,
                event,
                channel,
                recipients,
            } => write!(
                f,
                "Connection `{socket}` sent `{event}` on `{channel}` to {}.",
                connections(*recipients)
            ),
            Self::Published {
                event,
                channel,
                recipients,
            } => write!(
                f,
                "Event `{event}` published on `{channel}` to {}.",
                connections(*recipients)
            ),
            Self::Failed { socket, error } => write!(
                f,
                "Connection `{socket}` received error {}: {}",
                error.code(),
                error.message()
            ),
            // Mesh addition...
            Self::PeerConnected { node, address, version } => {
                write!(f, "Peer `{node}` linked at `{address}` (protocol v{version}).")
            }
            Self::PeerLost { node, reason } => write!(f, "Peer `{node}` lost: {reason}."),
            Self::HandshakeRefused { address, reason } => {
                write!(f, "Peer handshake with `{address}` refused: {reason}.")
            }
            Self::PeerOverflow { node } => {
                write!(f, "Peer `{node}` fell behind and its queue filled; closing the link.")
            }
            Self::PeerIgnored { node, what } => write!(f, "Ignored {what} from peer `{node}`."),
            Self::ResolveFailed { entry, reason } => write!(f, "Peer `{entry}` could not be resolved: {reason}."),
            Self::AddressChangedNode { address, before, after } => write!(
                f,
                "{address} answered as node {after}, but node {before} answered there and is still up; is a load balancer listed in REVERB_SCALING?"
            ),
        }
    }
}
