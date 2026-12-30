//! Mesh addition: several servers in one process, each on its own runtime, linked as a mesh.
//!
//! The harness comes first; the tests follow it.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use axum::http::StatusCode;
use futures_util::SinkExt as _;
use serde_json::{Value, json};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, timeout_at};

use super::tests::{Browser, Refuse, SECRET, front, raise_open_file_limit, signed_query_with};
use super::{Activity, Front, Log, serve, tls};
use crate::config::reverb::{App as Settings, Reverb, Tls};
use crate::mesh::config::{MeshSettings, PeerEntry, Timing};
use crate::mesh::handshake::{Identity, dial};
use crate::mesh::keys::{apps_fingerprint, keys_from};
use crate::mesh::socket::{Incoming, Outgoing, PeerSocket};
use crate::mesh::wire::{ChannelMembers, Envelope, Member, PROTOCOL, Question, Reply};
use crate::mesh::{MeshOptions, NodeId};

/// How long the harness waits for a cluster to reach a state before failing the test.
const PATIENCE: Duration = Duration::from_secs(5);

/// Servers linked as a mesh, in this process.
struct Cluster {
    nodes: Vec<Node>,
}

/// One server of a [`Cluster`], serving on its own runtime.
struct Node {
    address: SocketAddr,
    node_id: NodeId,
    /// Everything the server logged, in order.
    activities: mpsc::Receiver<Activity>,
    /// `http://{address}{path}`.
    base: String,
    runtime: Option<Runtime>,
    stop: Option<oneshot::Sender<()>>,
    served: Option<oneshot::Receiver<std::io::Result<()>>>,
    /// Keeps its connections to the server open between API requests.
    http: reqwest::Client,
}

impl Cluster {
    /// `n` servers that each list all `n` addresses, adjusted by `configure(index, …)`.
    async fn start(n: usize, configure: impl Fn(usize, &mut Reverb, &mut MeshSettings)) -> Cluster {
        Self::behind(n, |_| Front::default(), configure).await
    }

    /// Like [`Cluster::start`], with `front(index)` in front of each server's routes.
    async fn behind(
        n: usize,
        front: impl Fn(usize) -> Front,
        configure: impl Fn(usize, &mut Reverb, &mut MeshSettings),
    ) -> Cluster {
        raise_open_file_limit();
        let listeners: Vec<std::net::TcpListener> = (0..n)
            .map(|_| {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                listener.set_nonblocking(true).unwrap();
                listener
            })
            .collect();
        let peers: Vec<PeerEntry> = listeners
            .iter()
            .map(|listener| PeerEntry {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            })
            .collect();

        let nodes = listeners
            .into_iter()
            .enumerate()
            .map(|(index, listener)| {
                let mut reverb = Reverb {
                    apps: vec![Settings::new("app", "key", SECRET)],
                    ..Reverb::default()
                };
                let mut mesh = MeshSettings::new(peers.clone(), keys_from("base64:test", &[]));
                mesh.timing = Timing::fast();
                configure(index, &mut reverb, &mut mesh);
                Node::start(listener, reverb, front(index), mesh)
            })
            .collect();

        Cluster { nodes }
    }

    /// Waits until every live node has a settled link to every other live node.
    async fn settled(&self) {
        let live = self.nodes.iter().filter(|node| node.is_live()).count();
        self.until(|nodes| {
            nodes
                .iter()
                .filter(|node| node.is_live())
                .all(|node| node.connected() == live - 1)
        })
        .await;
    }

    /// Waits until `condition` holds for the nodes, failing the test if it doesn't in time.
    async fn until(&self, condition: impl Fn(&[Node]) -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !condition(&self.nodes) {
            let counts: Vec<usize> = self.nodes.iter().map(Node::connected).collect();
            assert!(
                Instant::now() < deadline,
                "the cluster didn't get there; connected peers per node: {counts:?}"
            );
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// The first activity that `pick` accepts on any of the nodes at `indexes`, with the node's index.
    async fn first_logged<T>(
        &mut self,
        indexes: &[usize],
        mut pick: impl FnMut(&Activity) -> Option<T>,
    ) -> Option<(usize, T)> {
        let deadline = Instant::now() + PATIENCE;
        while Instant::now() < deadline {
            for &index in indexes {
                while let Ok(activity) = self.nodes[index].activities.try_recv() {
                    if let Some(picked) = pick(&activity) {
                        return Some((index, picked));
                    }
                }
            }
            sleep(Duration::from_millis(10)).await;
        }

        None
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &self.nodes {
            crate::mesh::forget(&node.node_id);
        }
    }
}

impl Node {
    fn start(listener: std::net::TcpListener, reverb: Reverb, front: Front, mesh: MeshSettings) -> Node {
        let address = listener.local_addr().unwrap();
        let node_id = NodeId::random();
        let base = format!("http://{address}{}", prefix(&reverb));
        let tls = reverb
            .tls
            .as_ref()
            .map(|tls| tls::config(tls, std::path::Path::new("/")).unwrap());
        let (log, activities) = Log::new();
        let (stop, stopped) = oneshot::channel::<()>();
        let (done, served) = oneshot::channel();
        let options = MeshOptions {
            settings: mesh,
            node: node_id.clone(),
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let stop = async {
                let _ = stopped.await;
            };
            let result = serve(listener, &reverb, &front, tls, log, Some(options), stop).await;
            let _ = done.send(result);
        });

        Node {
            address,
            node_id,
            activities,
            base,
            runtime: Some(runtime),
            stop: Some(stop),
            served: Some(served),
            http: reqwest::Client::new(),
        }
    }

    fn is_live(&self) -> bool {
        self.runtime.is_some()
    }

    /// How many handshakes found this node talking to itself.
    fn myself_handshakes(&self) -> usize {
        crate::mesh::myself_handshakes(&self.node_id)
    }

    /// Closes this node's link to `other` without stopping either, and settles no new one until the guard drops.
    fn drop_link(&self, other: &Node) -> crate::mesh::HeldLink {
        crate::mesh::mesh_of(&self.node_id)
            .expect("a running node")
            .drop_link(&other.node_id)
    }

    /// How many peers this node has settled links with.
    fn connected(&self) -> usize {
        crate::mesh::peers_of(&self.node_id).map_or(0, |peers| peers.connected())
    }

    /// A browser connected to this node, with its socket ID.
    async fn browser(&self) -> Browser {
        let url = format!("{}/app/key?protocol=7", self.base.replacen("http", "ws", 1));
        let (socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let mut browser = Browser {
            socket,
            id: String::new(),
        };
        let established = browser.receive().await;
        assert_eq!(established["event"], "pusher:connection_established");
        browser.id = established["data"]["socket_id"].as_str().unwrap().to_owned();

        browser
    }

    /// A signed API request to this node; `path` leaves out the server's path prefix, and may end in a query.
    async fn api(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        let body = body.map(|body| body.to_string().into_bytes()).unwrap_or_default();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let (path, params) = path.split_once('?').unwrap_or((path, ""));
        let params = url::form_urlencoded::parse(params.as_bytes()).into_owned().collect();
        let query = signed_query_with(SECRET, method, path, params, &body, now.try_into().unwrap());
        let response = self
            .http
            .request(method.parse().unwrap(), format!("{}{path}", self.base))
            .query(&query)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        let status = StatusCode::from_u16(response.status().as_u16()).unwrap();

        (status, response.json().await.unwrap_or(Value::Null))
    }

    /// An unsigned `GET` of `path` on this node, outside its path prefix.
    async fn get(&self, path: &str) -> StatusCode {
        let response = reqwest::get(format!("http://{}{path}", self.address)).await.unwrap();

        StatusCode::from_u16(response.status().as_u16()).unwrap()
    }

    /// Stops the server cleanly, returning once `serve` has.
    async fn stop(&mut self) {
        let _ = self.stop.take().expect("a running node").send(());
        let served = self.served.take().expect("a running node");
        tokio::time::timeout(PATIENCE, served)
            .await
            .expect("the server to stop")
            .expect("the server's task to report")
            .unwrap();
        self.kill();
    }

    /// Ends the server at once, dropping its tasks and connections as a crash would.
    fn kill(&mut self) {
        // Dropping the runtime's tasks drops their sessions, whose members' `Left` deltas a link not yet dropped could
        // still send; a crashed server sends nothing, so its links end first...
        if let Some(mesh) = crate::mesh::mesh_of(&self.node_id) {
            mesh.cut();
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }

    /// Every activity logged from now until `period` passes, after those already waiting.
    async fn logged_within(&mut self, period: Duration) -> Vec<Activity> {
        let deadline = Instant::now() + period;
        let mut logged = Vec::new();
        while let Ok(Some(activity)) = timeout_at(deadline, self.activities.recv()).await {
            logged.push(activity);
        }

        logged
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

fn prefix(reverb: &Reverb) -> String {
    match reverb.path.trim_matches('/') {
        "" => String::new(),
        path => format!("/{path}"),
    }
}

fn connected_nodes(activities: &[Activity]) -> Vec<NodeId> {
    activities
        .iter()
        .filter_map(|activity| match activity {
            Activity::PeerConnected { node, .. } => Some(node.clone()),
            _ => None,
        })
        .collect()
}

fn refusal(activity: &Activity) -> Option<String> {
    match activity {
        Activity::HandshakeRefused { reason, .. } => Some(reason.clone()),
        _ => None,
    }
}

#[tokio::test]
async fn three_servers_link_each_pair_once() {
    let mut cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    for node in &cluster.nodes {
        assert_eq!(node.connected(), 2);
    }

    let ids: Vec<NodeId> = cluster.nodes.iter().map(|node| node.node_id.clone()).collect();
    for node in &mut cluster.nodes {
        let logged = node.logged_within(Duration::from_secs(1)).await;
        let connected = connected_nodes(&logged);
        assert_eq!(connected.len(), 2, "{logged:?}");
        let distinct: HashSet<&NodeId> = connected.iter().collect();
        let others: HashSet<&NodeId> = ids.iter().filter(|id| **id != node.node_id).collect();
        assert_eq!(distinct, others);
        assert_eq!(node.connected(), 2, "an extra link survived: {logged:?}");
    }
}

#[tokio::test]
async fn a_server_that_lists_itself_stops_dialing_itself() {
    let mut cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;

    for node in &mut cluster.nodes {
        let logged = node.logged_within(Duration::from_secs(1)).await;
        assert!(logged.iter().all(|activity| refusal(activity).is_none()), "{logged:?}");
        assert!(!connected_nodes(&logged).contains(&node.node_id), "{logged:?}");
    }

    // Each node reached itself, as dialer and listener, and then stopped dialing itself...
    let reached: Vec<usize> = cluster.nodes.iter().map(Node::myself_handshakes).collect();
    assert!(reached.iter().all(|&count| count >= 2), "{reached:?}");
    sleep(Duration::from_secs(1)).await;
    let later: Vec<usize> = cluster.nodes.iter().map(Node::myself_handshakes).collect();
    assert_eq!(later, reached);
}

#[tokio::test]
async fn a_server_with_another_app_key_is_refused() {
    let mut cluster = Cluster::start(3, |index, _, mesh| {
        if index == 2 {
            mesh.keys = keys_from("base64:other", &[]);
        }
    })
    .await;

    let (_, reason) = cluster
        .first_logged(&[0, 2], refusal)
        .await
        .expect("a refused handshake");
    assert!(reason.contains("no shared APP_KEY"), "{reason}");
    cluster
        .until(|nodes| nodes[0].connected() == 1 && nodes[1].connected() == 1)
        .await;
    // Long enough for several more rounds of dials...
    sleep(Duration::from_millis(500)).await;
    let counts: Vec<usize> = cluster.nodes.iter().map(Node::connected).collect();
    assert_eq!(counts, [1, 1, 0]);
}

#[tokio::test]
async fn a_server_serving_other_apps_is_refused() {
    let mut cluster = Cluster::start(3, |index, reverb, _| {
        if index == 2 {
            reverb.apps = vec![Settings::new("other", "key", SECRET)];
        }
    })
    .await;

    let (_, reason) = cluster
        .first_logged(&[0, 2], refusal)
        .await
        .expect("a refused handshake");
    assert!(reason.contains("app ID mismatch"), "{reason}");
    cluster
        .until(|nodes| nodes[0].connected() == 1 && nodes[1].connected() == 1)
        .await;
    assert_eq!(cluster.nodes[2].connected(), 0);
}

#[tokio::test]
async fn a_server_missing_from_the_others_lists_is_accepted() {
    let cluster = Cluster::start(3, |index, _, mesh| {
        if index < 2 {
            mesh.peers.truncate(2);
        }
    })
    .await;

    cluster.settled().await;
    for node in &cluster.nodes {
        assert_eq!(node.connected(), 2);
    }
}

#[tokio::test]
async fn peers_link_under_a_path_prefix() {
    let cluster = Cluster::start(3, |_, reverb, _| reverb.path = "/reverb".into()).await;

    cluster.settled().await;
    assert_eq!(cluster.nodes[0].get("/_mesh").await, StatusCode::NOT_FOUND);
    assert_ne!(cluster.nodes[0].get("/reverb/_mesh").await, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn peers_link_over_tls_without_checking_names() {
    /// Removes the directory, whether the test passes or not.
    struct TempDir(std::path::PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let directory = TempDir(std::env::temp_dir().join(format!("reverb-mesh-tls-{}", NodeId::random())));
    let directory = &directory.0;
    std::fs::create_dir_all(directory).unwrap();
    std::fs::write(directory.join("localhost.pem"), include_str!("testdata/localhost.pem")).unwrap();
    std::fs::write(
        directory.join("localhost-key.pem"),
        include_str!("testdata/localhost-key.pem"),
    )
    .unwrap();
    let tls = Tls {
        certificate: directory.join("localhost.pem"),
        key: Some(directory.join("localhost-key.pem")),
    };

    // The certificate names `localhost`, and peers dial `127.0.0.1`...
    let cluster = Cluster::start(3, |_, reverb, _| reverb.tls = Some(tls.clone())).await;
    cluster.settled().await;
}

/// A peer the test drives by hand, with the highest node ID there is, so the server it dials is the
/// arbiter and settles the link.
fn fake_peer() -> Identity {
    Identity {
        node: NodeId::from("f".repeat(32)),
        apps: apps_fingerprint(["app"]),
        keys: keys_from("base64:test", &[]),
        protocol: PROTOCOL,
    }
}

/// Opens `/_mesh` on `node` as `me` and handshakes, up to reading `Settled` and the server's presence snapshot.
async fn link_by_hand(node: &Node, me: &Identity) -> PeerSocket {
    link_over(node, me, tokio::net::TcpStream::connect(node.address).await.unwrap()).await
}

/// Like [`link_by_hand`], over `stream`, a connection to `node`.
async fn link_over(node: &Node, me: &Identity, stream: tokio::net::TcpStream) -> PeerSocket {
    let url = format!("ws://{}/_mesh", node.address);
    let (socket, _) = tokio_tungstenite::client_async(url, stream).await.unwrap();
    let mut socket = PeerSocket::from_tungstenite(socket);
    dial(&mut socket, me, Timing::fast().handshake_timeout).await.unwrap();
    assert!(matches!(
        socket.recv_envelope().await.unwrap(),
        Some(Envelope::Settled { .. })
    ));
    loop {
        match socket.recv_envelope().await.unwrap() {
            Some(Envelope::Snapshot { last: true, .. }) => break,
            Some(Envelope::Snapshot { .. }) => {}
            other => panic!("expected the presence snapshot, got {other:?}"),
        }
    }

    socket
}

#[tokio::test]
async fn a_silent_peer_is_dropped_after_the_liveness_timeout() {
    let mut cluster = Cluster::start(1, |_, _, _| {}).await;
    let timing = Timing::fast();
    let me = fake_peer();

    let started = Instant::now();
    let socket = link_by_hand(&cluster.nodes[0], &me).await;

    let (_, (node, reason)) = cluster
        .first_logged(&[0], |activity| match activity {
            Activity::PeerLost { node, reason } => Some((node.clone(), reason.clone())),
            _ => None,
        })
        .await
        .expect("the silent peer to be lost");
    let elapsed = started.elapsed();
    assert_eq!(node, me.node);
    assert_eq!(reason, "missed pings");
    assert!(
        elapsed >= timing.liveness_timeout && elapsed <= timing.liveness_timeout + Duration::from_secs(1),
        "lost after {elapsed:?}"
    );
    drop(socket);
}

#[tokio::test]
async fn messages_a_peer_cannot_read_are_ignored_and_keep_the_link() {
    let mut cluster = Cluster::start(1, |_, _, _| {}).await;
    let me = fake_peer();
    let (mut sink, _stream) = link_by_hand(&cluster.nodes[0], &me).await.split();

    // A type from a later release, and a later release's form of a known type...
    for text in [r#"{"type":"from_the_future"}"#, r#"{"type":"deliver","app":"app"}"#] {
        sink.send(Outgoing::Text(text.into())).await.unwrap();
    }
    sink.send(Outgoing::Ping).await.unwrap();

    for _ in 0..2 {
        let ignored = cluster.first_logged(&[0], |activity| match activity {
            Activity::PeerIgnored { node, .. } => Some(node.clone()),
            Activity::PeerLost { reason, .. } => panic!("the link closed: {reason}"),
            _ => None,
        });
        assert_eq!(ignored.await.map(|(_, node)| node), Some(me.node.clone()));
    }
    assert_eq!(cluster.nodes[0].connected(), 1);
}

#[tokio::test]
async fn a_peer_that_closes_first_gets_the_close_handshakes_reply() {
    use futures_util::StreamExt as _;

    let mut cluster = Cluster::start(1, |_, _, _| {}).await;
    let (mut sink, mut stream) = link_by_hand(&cluster.nodes[0], &fake_peer()).await.split();

    sink.send(Outgoing::Close).await.unwrap();

    // The server answers the close rather than drop the connection...
    let deadline = Instant::now() + PATIENCE;
    loop {
        match timeout_at(deadline, stream.next()).await.expect("the server's reply") {
            Some(Ok(Incoming::Close)) => break,
            Some(Ok(Incoming::Ping | Incoming::Pong)) => {}
            other => panic!("expected the server's close, got {other:?}"),
        }
    }
    let lost = cluster.first_logged(&[0], |activity| match activity {
        Activity::PeerLost { reason, .. } => Some(reason.clone()),
        _ => None,
    });
    assert_eq!(lost.await.map(|(_, reason)| reason).as_deref(), Some("closed by peer"));
}

#[tokio::test]
async fn the_mesh_route_skips_the_apps_middleware() {
    let cluster = Cluster::behind(3, |_| front(Refuse), |_, _, _| {}).await;

    cluster.settled().await;
    assert_eq!(cluster.nodes[0].get("/up").await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn without_scaling_there_is_no_mesh_route() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let reverb = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    tokio::spawn(async move {
        let pending = std::future::pending();
        serve(
            listener,
            &reverb,
            &Front::default(),
            None,
            Log::default(),
            None,
            pending,
        )
        .await
    });

    let status =
        |path: &'static str| async move { reqwest::get(format!("http://{address}{path}")).await.unwrap().status() };
    assert_eq!(status("/up").await, reqwest::StatusCode::OK);
    assert_eq!(status("/_mesh").await, reqwest::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_stopped_or_killed_server_is_lost_by_its_peers() {
    let mut cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let killed = cluster.nodes[2].node_id.clone();
    let stopped = cluster.nodes[1].node_id.clone();

    cluster.nodes[2].kill();
    let lost = |id: &NodeId| {
        let id = id.clone();
        move |activity: &Activity| matches!(activity, Activity::PeerLost { node, .. } if *node == id).then_some(())
    };
    assert!(cluster.first_logged(&[0], lost(&killed)).await.is_some());
    assert!(cluster.first_logged(&[1], lost(&killed)).await.is_some());
    cluster.settled().await;

    cluster.nodes[1].stop().await;
    assert!(cluster.first_logged(&[0], lost(&stopped)).await.is_some());
    cluster.settled().await;
    assert_eq!(cluster.nodes[0].connected(), 0);
}

#[tokio::test]
async fn each_server_in_a_cluster_serves_browsers_and_the_api() {
    let cluster = Cluster::start(2, |_, _, _| {}).await;
    cluster.settled().await;
    let node = &cluster.nodes[1];
    let mut browser = node.browser().await;
    browser.subscribe("orders", None).await;

    let (status, _) = node
        .api(
            "POST",
            "/apps/app/events",
            Some(json!({ "name": "OrderShipped", "channel": "orders", "data": "{\"id\":1}" })),
        )
        .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        browser.receive().await,
        json!({ "event": "OrderShipped", "channel": "orders", "data": { "id": 1 } })
    );
}

#[tokio::test]
async fn a_name_resolving_to_the_servers_links_them() {
    let cluster = Cluster::start(3, |_, _, mesh| {
        // `localhost` resolves to 127.0.0.1, and maybe to ::1, where nothing listens...
        for entry in &mut mesh.peers {
            entry.host = "localhost".into();
        }
    })
    .await;

    cluster.settled().await;
}

/// A listener that accepts connections and never answers them.
fn silent_peer() -> (std::net::TcpListener, PeerEntry) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();

    (
        listener,
        PeerEntry {
            host: "127.0.0.1".into(),
            port,
        },
    )
}

#[tokio::test]
async fn ready_waits_for_the_first_dials() {
    let (silent, entry) = silent_peer();
    let mut cluster = Cluster::start(1, |_, _, mesh| {
        mesh.peers.push(entry.clone());
        mesh.timing.ready_after = Duration::from_millis(1000);
        // The dial to the silent peer is still going when readiness gives up waiting for it...
        mesh.timing.dial_timeout = Duration::from_secs(10);
        mesh.timing.handshake_timeout = Duration::from_secs(10);
    })
    .await;
    let node = &mut cluster.nodes[0];
    let started = Instant::now();

    assert_eq!(node.get("/ready").await, StatusCode::SERVICE_UNAVAILABLE);
    sleep(Duration::from_millis(500)).await;
    assert_eq!(node.get("/ready").await, StatusCode::SERVICE_UNAVAILABLE);
    let deadline = started + Duration::from_millis(2000);
    while node.get("/ready").await != StatusCode::OK {
        assert!(Instant::now() < deadline, "not ready by ready_after + 1 s");
        sleep(Duration::from_millis(20)).await;
    }
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "ready before ready_after"
    );
    drop(silent);
}

#[tokio::test]
async fn ready_once_the_first_dials_have_ended() {
    let (silent, entry) = silent_peer();
    let cluster = Cluster::start(2, |_, _, mesh| {
        mesh.peers.push(entry.clone());
        mesh.timing.ready_after = Duration::from_secs(30);
        // The dial to the silent peer times out after 300 ms, and the others link at once...
    })
    .await;
    let started = Instant::now();

    let deadline = started + Duration::from_secs(3);
    for node in &cluster.nodes {
        while node.get("/ready").await != StatusCode::OK {
            assert!(Instant::now() < deadline, "not ready once the first dials ended");
            sleep(Duration::from_millis(20)).await;
        }
    }
    cluster.settled().await;
    drop(silent);
}

#[tokio::test]
async fn ready_reports_the_peers_and_sits_under_the_path_prefix() {
    let cluster = Cluster::start(2, |_, reverb, _| reverb.path = "/reverb".into()).await;
    cluster.settled().await;
    let node = &cluster.nodes[0];

    // Settled links don't mean this node's own first dials have ended...
    let deadline = Instant::now() + PATIENCE;
    let response = loop {
        let response = reqwest::get(format!("{}/ready", node.base)).await.unwrap();
        if response.status() == reqwest::StatusCode::OK {
            break response;
        }
        assert!(Instant::now() < deadline, "not ready: {}", response.status());
        sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({ "ready": true, "peers": 1 })
    );
    assert_eq!(node.get("/ready").await, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn ready_is_immediate_without_scaling() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let reverb = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    tokio::spawn(async move {
        let pending = std::future::pending();
        serve(
            listener,
            &reverb,
            &Front::default(),
            None,
            Log::default(),
            None,
            pending,
        )
        .await
    });

    let response = reqwest::get(format!("http://{address}/ready")).await.unwrap();

    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({ "ready": true, "peers": 0 })
    );
}

#[tokio::test]
async fn a_name_that_does_not_resolve_is_logged_and_does_not_hold_up_readiness() {
    let mut cluster = Cluster::start(1, |_, _, mesh| {
        mesh.peers.push(PeerEntry {
            host: "no-such-host.invalid".into(),
            port: 8080,
        });
        mesh.timing.ready_after = Duration::from_secs(30);
    })
    .await;

    let logged = cluster
        .first_logged(&[0], |activity| match activity {
            Activity::ResolveFailed { entry, .. } => Some(entry.clone()),
            _ => None,
        })
        .await;
    assert_eq!(
        logged.map(|(_, entry)| entry).as_deref(),
        Some("no-such-host.invalid:8080")
    );
    let deadline = Instant::now() + PATIENCE;
    while cluster.nodes[0].get("/ready").await != StatusCode::OK {
        assert!(Instant::now() < deadline, "not ready after the lookups failed");
        sleep(Duration::from_millis(20)).await;
    }
}

// The HTTP API, answered for the whole cluster.

/// How long the servers of [`cluster_with_browsers`] wait for answers: the default, so that a busy test machine's slow
/// answer isn't left out.
const ASK_TIMEOUT: Duration = Duration::from_secs(1);

/// Three servers with browsers on `orders`: one at node 0, two at node 1; and one on `presence-room`, as user 1, at
/// node 2. Returns the cluster and the browsers, which must stay connected.
async fn cluster_with_browsers() -> (Cluster, Vec<Browser>) {
    let cluster = Cluster::start(3, |_, _, mesh| mesh.timing.ask_timeout = ASK_TIMEOUT).await;
    cluster.settled().await;
    let mut browsers = Vec::new();
    for (index, channel) in [(0, "orders"), (1, "orders"), (1, "orders")] {
        let mut browser = cluster.nodes[index].browser().await;
        let succeeded = browser.subscribe(channel, None).await;
        assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
        browsers.push(browser);
    }
    let mut member = cluster.nodes[2].browser().await;
    let succeeded = member.subscribe("presence-room", Some(json!({ "user_id": 1 }))).await;
    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
    browsers.push(member);

    (cluster, browsers)
}

#[tokio::test]
async fn the_api_answers_for_the_whole_cluster() {
    let (cluster, _browsers) = cluster_with_browsers().await;
    let node = &cluster.nodes[0];

    let (status, connections) = node.api("GET", "/apps/app/connections", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(connections, json!({ "connections": 4 }));

    let (status, channels) = node
        .api("GET", "/apps/app/channels?info=subscription_count", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(channels["channels"]["orders"]["subscription_count"], 3, "{channels}");
    assert!(channels["channels"].get("presence-room").is_some(), "{channels}");

    let (status, orders) = node
        .api("GET", "/apps/app/channels/orders?info=subscription_count", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(orders, json!({ "occupied": true, "subscription_count": 3 }));

    let (status, room) = node
        .api("GET", "/apps/app/channels/presence-room?info=user_count", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(room["occupied"], true, "{room}");
    // Node 2 told node 0 of its member before it answered node 0's questions above...
    assert_eq!(room["user_count"], 1, "{room}");
}

#[tokio::test]
async fn events_with_info_report_cluster_counts() {
    let (cluster, _browsers) = cluster_with_browsers().await;

    let (status, answer) = cluster.nodes[2]
        .api(
            "POST",
            "/apps/app/events",
            Some(json!({ "name": "E", "data": "{}", "channel": "orders", "info": "subscription_count" })),
        )
        .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["channels"]["orders"]["subscription_count"], 3, "{answer}");
}

#[tokio::test]
async fn a_dead_peer_makes_answers_undercount_not_fail() {
    let (mut cluster, _browsers) = cluster_with_browsers().await;
    // Every node answers before the crash...
    let (_, connections) = cluster.nodes[0].api("GET", "/apps/app/connections", None).await;
    assert_eq!(connections, json!({ "connections": 4 }));

    cluster.nodes[1].kill();
    let started = Instant::now();
    let (status, connections) = cluster.nodes[0].api("GET", "/apps/app/connections", None).await;
    let elapsed = started.elapsed();

    assert_eq!(status, StatusCode::OK);
    // Node 0's browser and node 2's member survive...
    assert_eq!(connections, json!({ "connections": 2 }));
    assert!(
        elapsed <= ASK_TIMEOUT + Duration::from_secs(1),
        "answered after {elapsed:?}"
    );
}

#[tokio::test]
async fn batch_events_gather_once_for_the_events_that_ask() {
    let (cluster, _browsers) = cluster_with_browsers().await;

    let (status, answer) = cluster.nodes[0]
        .api(
            "POST",
            "/apps/app/batch_events",
            Some(json!({ "batch": [
                { "name": "E", "data": "{}", "channel": "orders", "info": "subscription_count" },
                { "name": "E", "data": "{}", "channel": "orders" },
                { "name": "E", "data": "{}", "channel": "presence-room", "info": "occupied" },
            ] })),
        )
        .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        answer,
        json!({ "batch": [{ "subscription_count": 3 }, {}, { "occupied": true }] })
    );
}

#[tokio::test]
async fn a_cache_channels_last_event_is_found_on_the_server_holding_it() {
    let cluster = Cluster::start(2, |_, _, mesh| mesh.timing.ask_timeout = ASK_TIMEOUT).await;
    cluster.settled().await;
    let mut browser = cluster.nodes[1].browser().await;
    browser.subscribe("cache-prices", None).await;
    let (status, _) = cluster.nodes[1]
        .api(
            "POST",
            "/apps/app/events",
            Some(json!({ "name": "PriceChanged", "channel": "cache-prices", "data": "{\"price\":10}" })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);

    let (status, details) = cluster.nodes[0]
        .api(
            "GET",
            "/apps/app/channels/cache-prices?info=cache,subscription_count",
            None,
        )
        .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        details,
        json!({
            "occupied": true,
            "subscription_count": 1,
            "cache": { "event": "PriceChanged", "channel": "cache-prices", "data": "{\"price\":10}" },
        })
    );
}

#[tokio::test]
async fn a_question_about_an_app_this_server_does_not_serve_goes_unanswered() {
    let mut cluster = Cluster::start(1, |_, _, _| {}).await;
    let me = fake_peer();
    let mut socket = link_by_hand(&cluster.nodes[0], &me).await;

    for (id, app) in [(7, "other"), (8, "app")] {
        let question = Question::Connections { app: app.into() };
        socket.send(&Envelope::Ask { id, question }).await.unwrap();
    }

    // The first answer is to the second question...
    let answer = tokio::time::timeout(PATIENCE, socket.recv_envelope())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        answer,
        Some(Envelope::Answer {
            id: 8,
            reply: Reply::Connections { count: 0 },
            last: true
        })
    );
    let ignored = cluster
        .first_logged(&[0], |activity| match activity {
            Activity::PeerIgnored { node, what } => Some((node.clone(), what.clone())),
            _ => None,
        })
        .await;
    let (_, (node, what)) = ignored.expect("the question to be logged");
    assert_eq!(node, me.node);
    assert!(what.contains("`other`"), "{what}");
}

#[tokio::test]
async fn a_question_of_an_unknown_kind_is_answered_empty_and_logged() {
    use futures_util::StreamExt as _;

    let mut cluster = Cluster::start(1, |_, _, _| {}).await;
    let me = fake_peer();
    let (mut sink, mut stream) = link_by_hand(&cluster.nodes[0], &me).await.split();

    // A question a later protocol version may ask...
    let ask = r#"{"type":"ask","id":9,"question":{"kind":"from_the_future","app":"app"}}"#;
    sink.send(Outgoing::Text(ask.into())).await.unwrap();

    let answer = tokio::time::timeout(PATIENCE, async {
        loop {
            match stream.next().await {
                Some(Ok(Incoming::Text(text))) => return crate::mesh::wire::decode(&text).unwrap(),
                Some(Ok(_)) => {}
                other => panic!("the link ended: {other:?}"),
            }
        }
    })
    .await
    .expect("an answer before the asker's timeout");
    assert_eq!(
        answer,
        Envelope::Answer {
            id: 9,
            reply: Reply::Unknown,
            last: true
        }
    );
    let ignored = cluster
        .first_logged(&[0], |activity| match activity {
            Activity::PeerIgnored { node, what } => Some((node.clone(), what.clone())),
            _ => None,
        })
        .await;
    let (_, (node, what)) = ignored.expect("the question to be logged");
    assert_eq!(node, me.node);
    assert!(what.contains("unknown kind"), "{what}");
}

#[tokio::test]
async fn a_peer_that_never_answers_holds_the_api_only_until_the_timeout() {
    let cluster = Cluster::start(1, |_, _, _| {}).await;
    let ask_timeout = Timing::fast().ask_timeout;
    let node = &cluster.nodes[0];
    let _browser = {
        let mut browser = node.browser().await;
        browser.subscribe("orders", None).await;
        browser
    };
    // A peer that keeps its link alive and answers nothing...
    let (mut sink, stream) = link_by_hand(node, &fake_peer()).await.split();
    let pinging = tokio::spawn(async move {
        loop {
            if sink.send(Outgoing::Ping).await.is_err() {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    });

    let started = Instant::now();
    let (status, connections) = node.api("GET", "/apps/app/connections", None).await;
    let elapsed = started.elapsed();

    assert_eq!(status, StatusCode::OK);
    assert_eq!(connections, json!({ "connections": 1 }));
    assert_eq!(node.connected(), 1, "the silent peer was still linked");
    assert!(
        elapsed >= ask_timeout && elapsed <= ask_timeout + Duration::from_secs(1),
        "answered after {elapsed:?}"
    );
    pinging.abort();
    drop(stream);
}

#[tokio::test]
async fn a_large_answer_arrives_in_parts_and_keeps_the_link() {
    const CHANNELS: usize = 30;
    let mut cluster = Cluster::start(2, |_, _, mesh| mesh.timing.ask_timeout = ASK_TIMEOUT).await;
    cluster.settled().await;
    let mut browser = cluster.nodes[1].browser().await;
    // Each channel caches an event of about 4 KB: together far more than a link takes in one message...
    let data = json!({ "padding": "x".repeat(4000) }).to_string();
    for index in 0..CHANNELS {
        let channel = format!("cache-{index:02}");
        browser.subscribe(&channel, None).await;
        browser.receive().await;
        let event = json!({ "name": "E", "channel": channel, "data": data });
        let (status, _) = cluster.nodes[1].api("POST", "/apps/app/events", Some(event)).await;
        assert_eq!(status, StatusCode::OK);
        browser.receive().await;
    }

    let (status, answer) = cluster.nodes[0]
        .api("GET", "/apps/app/channels?info=subscription_count,cache", None)
        .await;

    assert_eq!(status, StatusCode::OK);
    let channels = answer["channels"].as_object().expect("a channel list");
    assert_eq!(channels.len(), CHANNELS);
    for (name, details) in channels {
        assert_eq!(details["subscription_count"], 1, "{name}");
        assert_eq!(details["cache"]["channel"], name.as_str(), "{name}");
    }
    let logged = cluster.nodes[0].logged_within(Duration::from_millis(300)).await;
    assert!(
        logged
            .iter()
            .all(|activity| !matches!(activity, Activity::PeerLost { .. })),
        "{logged:?}"
    );
    assert_eq!(cluster.nodes[0].connected(), 1);
}

// Fan-out: events, whispers and terminations reach every server.

/// The next message that isn't one of the server's own `pusher_internal:` messages, such as a presence member coming
/// or going.
async fn next_event(browser: &mut Browser) -> Value {
    loop {
        let message = browser.receive().await;
        if !message["event"]
            .as_str()
            .unwrap_or_default()
            .starts_with("pusher_internal:")
        {
            return message;
        }
    }
}

/// Waits for the server to close `browser`'s connection, skipping whatever it sends first.
async fn closes(browser: &mut Browser) {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::tungstenite::Message;

    let deadline = Instant::now() + PATIENCE;
    loop {
        match timeout_at(deadline, browser.socket.next()).await {
            Err(_) => panic!("the connection is still open"),
            Ok(None | Some(Err(_) | Ok(Message::Close(_)))) => return,
            Ok(Some(Ok(_))) => {}
        }
    }
}

#[tokio::test]
async fn events_reach_subscribers_on_every_server_except_the_sender() {
    let cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let mut browsers = Vec::new();
    for node in &cluster.nodes {
        let mut browser = node.browser().await;
        browser.subscribe("orders", None).await;
        browsers.push(browser);
    }

    let event = json!({ "name": "E", "channel": "orders", "data": "{}", "socket_id": browsers[1].id });
    let (status, _) = cluster.nodes[1].api("POST", "/apps/app/events", Some(event)).await;

    assert_eq!(status, StatusCode::OK);
    for index in [0, 2] {
        assert_eq!(
            browsers[index].receive().await,
            json!({ "event": "E", "channel": "orders", "data": {} })
        );
    }
    browsers[1].receives_nothing().await;
}

#[tokio::test]
async fn each_server_keeps_its_own_order_and_nothing_repeats() {
    const EVENTS: usize = 200;
    let cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let mut browser = cluster.nodes[2].browser().await;
    browser.subscribe("orders", None).await;

    for n in 0..EVENTS {
        let event = json!({ "name": "E", "channel": "orders", "data": json!({ "n": n }).to_string() });
        let (status, _) = cluster.nodes[0].api("POST", "/apps/app/events", Some(event)).await;
        assert_eq!(status, StatusCode::OK);
    }

    for n in 0..EVENTS {
        assert_eq!(browser.receive().await["data"], json!({ "n": n }));
    }
    browser.receives_nothing().await;
}

#[tokio::test]
async fn whispers_cross_servers_with_the_senders_user_id() {
    let cluster = Cluster::start(2, |_, _, _| {}).await;
    cluster.settled().await;
    let mut sender = cluster.nodes[0].browser().await;
    sender.subscribe("presence-room", Some(json!({ "user_id": 1 }))).await;
    let mut other = cluster.nodes[1].browser().await;
    other.subscribe("presence-room", Some(json!({ "user_id": 2 }))).await;

    sender
        .send(json!({ "event": "client-typing", "channel": "presence-room", "data": { "name": "Taylor" } }))
        .await;

    assert_eq!(
        next_event(&mut other).await,
        json!({ "event": "client-typing", "channel": "presence-room", "data": { "name": "Taylor" }, "user_id": 1 })
    );
}

#[tokio::test]
async fn terminating_a_user_closes_their_connections_everywhere() {
    let cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let mut tabs = Vec::new();
    for index in [0, 2] {
        let mut tab = cluster.nodes[index].browser().await;
        tab.subscribe("presence-room", Some(json!({ "user_id": 5 }))).await;
        tabs.push(tab);
    }

    let (status, _) = cluster.nodes[1]
        .api("POST", "/apps/app/users/5/terminate_connections", Some(json!({})))
        .await;

    assert_eq!(status, StatusCode::OK);
    for tab in &mut tabs {
        closes(tab).await;
    }
}

#[tokio::test]
async fn a_delivery_for_an_app_this_server_does_not_serve_is_ignored() {
    let mut cluster = Cluster::start(1, |_, _, _| {}).await;
    let me = fake_peer();
    let mut browser = cluster.nodes[0].browser().await;
    browser.subscribe("orders", None).await;
    let mut socket = link_by_hand(&cluster.nodes[0], &me).await;

    let deliver = Envelope::Deliver {
        app: "other".into(),
        channel: "orders".into(),
        frame: r#"{"event":"E","channel":"orders"}"#.into(),
        except: None,
        cache: false,
        at: 1,
    };
    socket.send(&deliver).await.unwrap();

    let ignored = cluster
        .first_logged(&[0], |activity| match activity {
            Activity::PeerIgnored { what, .. } => Some(what.clone()),
            _ => None,
        })
        .await;
    let (_, what) = ignored.expect("the delivery to be logged");
    assert!(what.contains("`other`"), "{what}");
    browser.receives_nothing().await;
}

#[tokio::test]
async fn a_cache_channel_replays_the_newest_event_held_anywhere() {
    let cluster = Cluster::start(3, |_, _, mesh| mesh.timing.ask_timeout = ASK_TIMEOUT).await;
    cluster.settled().await;
    let mut holder = cluster.nodes[0].browser().await;
    let succeeded = holder.subscribe("cache-prices", None).await;
    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
    // No server has an event for the channel yet...
    assert_eq!(
        holder.receive().await,
        json!({ "event": "pusher:cache_miss", "channel": "cache-prices" })
    );
    let event = json!({ "name": "E1", "channel": "cache-prices", "data": "{\"price\":1}" });
    let (status, _) = cluster.nodes[0].api("POST", "/apps/app/events", Some(event)).await;
    assert_eq!(status, StatusCode::OK);
    let e1 = json!({ "event": "E1", "channel": "cache-prices", "data": { "price": 1 } });
    assert_eq!(holder.receive().await, e1);

    let mut newcomer = cluster.nodes[1].browser().await;
    let succeeded = newcomer.subscribe("cache-prices", None).await;
    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
    assert_eq!(newcomer.receive().await, e1);

    let mut missing = cluster.nodes[2].browser().await;
    let started = Instant::now();
    let succeeded = missing.subscribe("cache-other", None).await;
    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
    assert_eq!(
        missing.receive().await,
        json!({ "event": "pusher:cache_miss", "channel": "cache-other" })
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed <= ASK_TIMEOUT + Duration::from_secs(1),
        "missed after {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_peer_doesnt_slow_the_others() {
    // How many events at most it takes the stuck peer's link to overflow: its socket's send buffer, which the host
    // sizes (often 4 MB, 16 MB or more on tuned hosts), then its queue of 64...
    const MAX_EVENTS: usize = 50_000;
    let mut cluster = Cluster::start(2, |index, _, mesh| {
        if index == 0 {
            mesh.queue_capacity = 64;
        }
    })
    .await;
    cluster.settled().await;
    let me = fake_peer();
    // A peer that keeps its link alive and never reads it, over a connection whose receive window is small, so the
    // server's writes to it soon stop...
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let stream = socket.connect(cluster.nodes[0].address).await.unwrap();
    let (mut sink, stream) = link_over(&cluster.nodes[0], &me, stream).await.split();
    let pinging = tokio::spawn(async move {
        loop {
            if sink.send(Outgoing::Ping).await.is_err() {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    });
    cluster.until(|nodes| nodes[0].connected() == 2).await;
    let mut browser = cluster.nodes[1].browser().await;
    browser.subscribe("orders", None).await;

    // The other server's browser receives every event in order, then `Done`...
    let receiving = tokio::spawn(async move {
        let mut n = 0;
        loop {
            let event = browser.receive().await;
            if event["event"] == "Done" {
                return (n, Instant::now());
            }
            assert_eq!(event["data"]["n"], n, "out of order");
            n += 1;
        }
    });
    // Events large enough that the stuck peer's link fills its socket's buffers, then its queue; published until it
    // does, whatever the host's buffers...
    let data = json!({ "padding": "x".repeat(4000) }).to_string();
    let mut slowest = Duration::ZERO;
    let mut published = 0;
    let mut overflowed = false;
    while !overflowed {
        assert!(published < MAX_EVENTS, "the stuck peer's link never overflowed");
        let data = data.replacen('{', &format!("{{\"n\":{published},"), 1);
        let event = json!({ "name": "E", "channel": "orders", "data": data });
        let posted = Instant::now();
        let (status, _) = cluster.nodes[0].api("POST", "/apps/app/events", Some(event)).await;
        slowest = slowest.max(posted.elapsed());
        assert_eq!(status, StatusCode::OK);
        published += 1;
        if published % 50 == 0 {
            while let Ok(activity) = cluster.nodes[0].activities.try_recv() {
                overflowed |= matches!(activity, Activity::PeerOverflow { node } if node == me.node);
            }
        }
    }
    let event = json!({ "name": "Done", "channel": "orders", "data": "{}" });
    let done = Instant::now();
    let (status, _) = cluster.nodes[0].api("POST", "/apps/app/events", Some(event)).await;
    assert_eq!(status, StatusCode::OK);

    // Publishing never waits on the stuck peer: well under the 1 s a question waits, even on a busy machine...
    assert!(slowest <= Duration::from_millis(250), "a POST took {slowest:?}");
    // The other server keeps up with the events, so its browser has them all within 2 s of the last...
    let (received, at) = receiving.await.unwrap();
    assert_eq!(received, published);
    let lag = at.saturating_duration_since(done);
    assert!(
        lag <= Duration::from_secs(2),
        "received {lag:?} after the last was published"
    );
    pinging.abort();
    drop(stream);
}

// Presence: each server's members, known on every server.

/// A crash grace long enough that a test which reconnects a link can tell the reconnect's snapshot from the grace.
const LONG_GRACE: Duration = Duration::from_secs(3);

/// A browser at `node` subscribed to `presence-room` as `member`, past its `subscription_succeeded`.
async fn join(node: &Node, member: Value) -> Browser {
    let mut browser = node.browser().await;
    let succeeded = browser.subscribe("presence-room", Some(member)).await;
    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");

    browser
}

async fn leave(browser: &mut Browser) {
    browser
        .send(json!({ "event": "pusher:unsubscribe", "data": { "channel": "presence-room" } }))
        .await;
}

/// The next member coming or going that `browser` is told of: `("added" | "removed", user ID)`.
async fn member_change(browser: &mut Browser) -> (&'static str, Value) {
    loop {
        let message = browser.receive().await;
        match message["event"].as_str() {
            Some("pusher_internal:member_added") => return ("added", message["data"]["user_id"].clone()),
            Some("pusher_internal:member_removed") => return ("removed", message["data"]["user_id"].clone()),
            _ => {}
        }
    }
}

/// A user ID as the server compares them, so `1` and `"1"` read alike.
fn user_key(id: &Value) -> String {
    id.as_str().map_or_else(|| id.to_string(), str::to_owned)
}

/// The user IDs `node` lists for `presence-room`, sorted.
async fn users(node: &Node) -> Vec<String> {
    let (status, body) = node.api("GET", "/apps/app/channels/presence-room/users", None).await;
    if status == StatusCode::NOT_FOUND {
        return Vec::new();
    }
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut users: Vec<String> = body["users"]
        .as_array()
        .expect("a user list")
        .iter()
        .map(|user| user_key(&user["id"]))
        .collect();
    users.sort();

    users
}

/// Waits until `node` lists exactly `expected` for `presence-room`.
async fn users_become(node: &Node, expected: &[&str]) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let listed = users(node).await;
        if listed == expected {
            return;
        }
        assert!(Instant::now() < deadline, "listed {listed:?}, expected {expected:?}");
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_user_on_two_servers_counts_once_and_leaves_when_gone_from_both() {
    let cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let observer_node = &cluster.nodes[0];
    let mut observer = join(observer_node, json!({ "user_id": 100 })).await;

    let mut first = join(&cluster.nodes[1], json!({ "user_id": 7 })).await;
    assert_eq!(member_change(&mut observer).await, ("added", json!(7)));
    assert_eq!(users(observer_node).await, ["100", "7"]);

    // A second tab, on another server...
    let mut second = join(&cluster.nodes[2], json!({ "user_id": 7 })).await;
    observer.receives_nothing().await;
    assert_eq!(users(observer_node).await, ["100", "7"]);

    leave(&mut first).await;
    observer.receives_nothing().await;
    assert_eq!(users(observer_node).await, ["100", "7"]);

    leave(&mut second).await;
    assert_eq!(member_change(&mut observer).await, ("removed", json!(7)));
    observer.receives_nothing().await;
    assert_eq!(users(observer_node).await, ["100"]);
}

#[tokio::test]
async fn subscription_succeeded_lists_members_from_every_server() {
    let cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let _one = join(&cluster.nodes[1], json!({ "user_id": 1 })).await;
    let _two = join(&cluster.nodes[2], json!({ "user_id": 2 })).await;
    users_become(&cluster.nodes[0], &["1", "2"]).await;

    let mut newcomer = cluster.nodes[0].browser().await;
    let succeeded = newcomer.subscribe("presence-room", Some(json!({ "user_id": 3 }))).await;

    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
    let presence = &succeeded["data"]["presence"];
    assert_eq!(presence["count"], 3, "{succeeded}");
    let mut ids: Vec<String> = presence["ids"].as_array().unwrap().iter().map(user_key).collect();
    ids.sort();
    assert_eq!(ids, ["1", "2", "3"]);
}

#[tokio::test]
async fn subscribing_again_as_another_user_removes_the_first_on_every_server() {
    let cluster = Cluster::start(2, |_, _, _| {}).await;
    cluster.settled().await;
    let mut here = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;
    let mut there = join(&cluster.nodes[1], json!({ "user_id": 200 })).await;
    assert_eq!(member_change(&mut here).await, ("added", json!(200)));
    let mut browser = join(&cluster.nodes[0], json!({ "user_id": 1 })).await;
    assert_eq!(member_change(&mut here).await, ("added", json!(1)));
    assert_eq!(member_change(&mut there).await, ("added", json!(1)));

    let succeeded = browser.subscribe("presence-room", Some(json!({ "user_id": 2 }))).await;

    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
    for observer in [&mut here, &mut there] {
        assert_eq!(member_change(observer).await, ("removed", json!(1)));
        assert_eq!(member_change(observer).await, ("added", json!(2)));
    }
    users_become(&cluster.nodes[1], &["100", "2", "200"]).await;
    users_become(&cluster.nodes[0], &["100", "2", "200"]).await;
}

#[tokio::test]
async fn numeric_and_string_ids_name_one_user_across_servers() {
    let cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;

    let mut number = join(&cluster.nodes[1], json!({ "user_id": 1 })).await;
    assert_eq!(member_change(&mut observer).await, ("added", json!(1)));
    let mut text = join(&cluster.nodes[2], json!({ "user_id": "1" })).await;
    observer.receives_nothing().await;
    let (_, room) = cluster.nodes[0]
        .api("GET", "/apps/app/channels/presence-room?info=user_count", None)
        .await;
    assert_eq!(room["user_count"], 2, "{room}");

    leave(&mut number).await;
    leave(&mut text).await;
    let (event, user) = member_change(&mut observer).await;
    assert_eq!((event, user_key(&user)), ("removed", "1".to_owned()));
    observer.receives_nothing().await;
    users_become(&cluster.nodes[0], &["100"]).await;
}

#[tokio::test]
async fn a_killed_servers_members_leave_after_the_grace() {
    let mut cluster = Cluster::start(2, |_, _, _| {}).await;
    cluster.settled().await;
    let timing = Timing::fast();
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;
    let _member = join(&cluster.nodes[1], json!({ "user_id": 9 })).await;
    assert_eq!(member_change(&mut observer).await, ("added", json!(9)));

    let killed = Instant::now();
    cluster.nodes[1].kill();
    let change = member_change(&mut observer).await;
    let elapsed = killed.elapsed();

    assert_eq!(change, ("removed", json!(9)));
    assert!(
        elapsed >= timing.crash_grace
            && elapsed <= timing.liveness_timeout + timing.crash_grace + Duration::from_secs(1),
        "removed {elapsed:?} after the kill"
    );
}

#[tokio::test]
async fn members_who_left_while_a_link_was_down_are_removed_by_the_snapshot() {
    let mut cluster = Cluster::start(2, |_, _, mesh| mesh.timing.crash_grace = LONG_GRACE).await;
    cluster.settled().await;
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;
    let mut member = join(&cluster.nodes[1], json!({ "user_id": 9 })).await;
    assert_eq!(member_change(&mut observer).await, ("added", json!(9)));

    let dropped = Instant::now();
    let held = cluster.nodes[1].drop_link(&cluster.nodes[0]);
    cluster
        .until(|nodes| nodes[0].connected() == 0 && nodes[1].connected() == 0)
        .await;
    leave(&mut member).await;
    let left = cluster.first_logged(&[1], |activity| {
        matches!(activity, Activity::Unsubscribed { channel, .. } if channel == "presence-room").then_some(())
    });
    assert!(left.await.is_some(), "the member to leave");
    // The leave reached no other server...
    observer.receives_nothing().await;

    drop(held);
    cluster.settled().await;
    assert_eq!(member_change(&mut observer).await, ("removed", json!(9)));
    let elapsed = dropped.elapsed();
    assert!(elapsed < LONG_GRACE, "removed {elapsed:?} after the drop, by the grace");
    observer.receives_nothing().await;
    users_become(&cluster.nodes[0], &["100"]).await;
}

#[tokio::test]
async fn a_large_presence_channel_survives_a_reconnect() {
    const MEMBERS: usize = 300;
    let mut cluster = Cluster::start(2, |_, _, mesh| {
        mesh.chunk_bytes = 1024;
        mesh.timing.crash_grace = LONG_GRACE;
    })
    .await;
    cluster.settled().await;
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": "observer" })).await;
    let mut members = Vec::new();
    for user in 0..MEMBERS {
        members.push(
            join(
                &cluster.nodes[1],
                json!({ "user_id": user, "user_info": { "name": "x".repeat(20) } }),
            )
            .await,
        );
    }
    for _ in 0..MEMBERS {
        assert_eq!(member_change(&mut observer).await.0, "added");
    }

    let held = cluster.nodes[1].drop_link(&cluster.nodes[0]);
    let lost = cluster.first_logged(&[0], |activity| {
        matches!(activity, Activity::PeerLost { .. }).then_some(())
    });
    assert!(lost.await.is_some(), "the link to drop");
    let dropped = Instant::now();
    // A member leaves while the link is down, which only the snapshot tells the observer's server...
    drop(members.swap_remove(150));
    let deadline = Instant::now() + PATIENCE;
    loop {
        let (_, room) = cluster.nodes[1]
            .api("GET", "/apps/app/channels/presence-room?info=user_count", None)
            .await;
        if room["user_count"] == MEMBERS {
            break;
        }
        assert!(Instant::now() < deadline, "the member never left: {room}");
        sleep(Duration::from_millis(10)).await;
    }
    drop(held);
    let relinked = cluster.first_logged(&[0], |activity| {
        matches!(activity, Activity::PeerConnected { .. }).then_some(())
    });
    assert!(relinked.await.is_some(), "the link to settle again");
    cluster.settled().await;

    // The snapshot's chunks arrive and apply, removing that member long before the crash grace would...
    let removed = tokio::time::timeout(LONG_GRACE, member_change(&mut observer)).await;
    assert_eq!(removed.ok(), Some(("removed", json!(150))));
    assert!(
        dropped.elapsed() < LONG_GRACE / 2,
        "removed {:?} after the link dropped",
        dropped.elapsed()
    );
    // ...and nobody else...
    let quiet = tokio::time::timeout(Duration::from_millis(1000), member_change(&mut observer)).await;
    assert!(quiet.is_err(), "a member changed: {quiet:?}");
    let (_, room) = cluster.nodes[0]
        .api("GET", "/apps/app/channels/presence-room?info=user_count", None)
        .await;
    assert_eq!(room["user_count"], MEMBERS, "{room}");
    drop(members);
}

#[tokio::test]
async fn a_server_that_says_bye_keeps_its_members_until_the_bye_grace() {
    let cluster = Cluster::start(1, |_, _, _| {}).await;
    let timing = Timing::fast();
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;
    let mut socket = link_by_hand(&cluster.nodes[0], &fake_peer()).await;
    let Value::Object(data) = json!({ "user_id": 9 }) else {
        unreachable!()
    };
    let snapshot = Envelope::Snapshot {
        app: "app".into(),
        channels: vec![ChannelMembers {
            channel: "presence-room".into(),
            members: vec![Member { data, at: 1 }],
        }],
        last: true,
    };
    socket.send(&snapshot).await.unwrap();
    assert_eq!(member_change(&mut observer).await, ("added", json!(9)));

    // A server shutting down says `Bye`, then its members leave as it closes their connections...
    // The server may start its grace before the send returns...
    let said = Instant::now();
    socket.send(&Envelope::Bye).await.unwrap();
    let left = Envelope::Left {
        app: "app".into(),
        channel: "presence-room".into(),
        user_id: json!(9),
    };
    socket.send(&left).await.unwrap();
    // The fake peer sends no pings, so its link also ends, before the bye grace does...
    let change = member_change(&mut observer).await;
    let elapsed = said.elapsed();

    assert_eq!(change, ("removed", json!(9)));
    assert!(
        elapsed >= timing.bye_grace && elapsed <= timing.bye_grace + Duration::from_secs(1),
        "removed {elapsed:?} after the bye"
    );
    observer.receives_nothing().await;
}

// Shutdown: a server that stops cleanly, as a rolling restart stops each in turn.

/// Waits for the server to tell `browser` to reconnect, then to close its connection.
async fn told_to_reconnect(browser: &mut Browser) {
    loop {
        let message = browser.receive().await;
        if message["event"] == "pusher:error" {
            assert_eq!(message["data"]["code"], 4200, "{message}");
            break;
        }
    }
    closes(browser).await;
}

#[tokio::test]
async fn a_cleanly_stopped_servers_users_dont_flicker() {
    let mut cluster = Cluster::start(3, |_, _, _| {}).await;
    cluster.settled().await;
    let timing = Timing::fast();
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;
    let mut member = join(&cluster.nodes[1], json!({ "user_id": 7 })).await;
    assert_eq!(member_change(&mut observer).await, ("added", json!(7)));

    let stopped = Instant::now();
    let (stopping, others) = cluster.nodes.split_at_mut(2);
    let survivor = &others[0];
    // The browser reconnects at once, through the load balancer, to another server...
    let ((), rejoined) = tokio::join!(stopping[1].stop(), async {
        told_to_reconnect(&mut member).await;
        join(survivor, json!({ "user_id": 7 })).await
    });

    let quiet = timeout_at(
        stopped + timing.bye_grace + Duration::from_millis(500),
        member_change(&mut observer),
    )
    .await;
    assert!(quiet.is_err(), "a member changed: {quiet:?}");
    users_become(&cluster.nodes[0], &["100", "7"]).await;
    drop(rejoined);
}

#[tokio::test]
async fn a_cleanly_stopped_servers_users_who_dont_return_leave_after_the_bye_grace() {
    let mut cluster = Cluster::start(2, |_, _, _| {}).await;
    cluster.settled().await;
    let timing = Timing::fast();
    let mut observer = join(&cluster.nodes[0], json!({ "user_id": 100 })).await;
    let _member = join(&cluster.nodes[1], json!({ "user_id": 8 })).await;
    assert_eq!(member_change(&mut observer).await, ("added", json!(8)));

    let stopped = Instant::now();
    cluster.nodes[1].stop().await;
    let change = member_change(&mut observer).await;
    let elapsed = stopped.elapsed();

    assert_eq!(change, ("removed", json!(8)));
    assert!(
        elapsed >= timing.bye_grace - Duration::from_millis(100)
            && elapsed <= timing.bye_grace + Duration::from_secs(1),
        "removed {elapsed:?} after the stop"
    );
    observer.receives_nothing().await;
}

#[tokio::test]
async fn ready_turns_503_when_stopping() {
    let mut cluster = Cluster::start(2, |_, _, _| {}).await;
    cluster.settled().await;
    // A peer that falls silent as the server stops, so that its link takes the liveness timeout to close and the
    // server drains for that long. The test relies on that: `Mesh::close` waits for the silent peer's link to end,
    // and without it the server stops listening a few milliseconds after it begins to drain...
    let (mut sink, stream) = link_by_hand(&cluster.nodes[1], &fake_peer()).await.split();
    let pinging = tokio::spawn(async move {
        loop {
            if sink.send(Outgoing::Ping).await.is_err() {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    });
    let deadline = Instant::now() + PATIENCE;
    while cluster.nodes[1].get("/ready").await != StatusCode::OK {
        assert!(Instant::now() < deadline, "node 1 never became ready");
        sleep(Duration::from_millis(20)).await;
    }

    let address = cluster.nodes[1].address;
    pinging.abort();
    let ((), (unavailable, refused, refused_peers)) = tokio::join!(cluster.nodes[1].stop(), async move {
        let (mut unavailable, mut refused, mut refused_peers) = (0, 0, 0);
        // Until the server stops listening...
        while let Ok(response) = reqwest::get(format!("http://{address}/ready")).await {
            if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                unavailable += 1;
                match tokio_tungstenite::connect_async(format!("ws://{address}/app/key?protocol=7")).await {
                    Err(tokio_tungstenite::tungstenite::Error::Http(response))
                        if response.status() == StatusCode::SERVICE_UNAVAILABLE =>
                    {
                        refused += 1;
                    }
                    Ok(_) => panic!("a browser connected to a draining server"),
                    // The server stopped listening meanwhile...
                    Err(_) => {}
                }
                // Nor does a peer link with it...
                match tokio_tungstenite::connect_async(format!("ws://{address}/_mesh")).await {
                    Err(tokio_tungstenite::tungstenite::Error::Http(response))
                        if response.status() == StatusCode::SERVICE_UNAVAILABLE =>
                    {
                        refused_peers += 1;
                    }
                    Ok(_) => panic!("a peer's upgrade was accepted by a draining server"),
                    Err(_) => {}
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
        (unavailable, refused, refused_peers)
    });

    assert!(unavailable >= 1, "/ready never answered 503 while stopping");
    assert!(refused >= 1, "no upgrade was refused while stopping");
    assert!(refused_peers >= 1, "no peer upgrade was refused while stopping");
    drop(stream);
}
