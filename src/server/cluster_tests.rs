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

use super::tests::{Browser, Refuse, SECRET, front, signed_query};
use super::{Activity, Front, Log, serve, tls};
use crate::config::reverb::{App as Settings, Reverb, Tls};
use crate::mesh::config::{MeshSettings, PeerEntry, Timing};
use crate::mesh::handshake::{Identity, dial};
use crate::mesh::keys::{apps_fingerprint, keys_from};
use crate::mesh::socket::{Outgoing, PeerSocket};
use crate::mesh::wire::{Envelope, PROTOCOL};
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
        }
    }

    fn is_live(&self) -> bool {
        self.runtime.is_some()
    }

    /// How many handshakes found this node talking to itself.
    fn myself_handshakes(&self) -> usize {
        crate::mesh::myself_handshakes(&self.node_id)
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

    /// A signed API request to this node; `path` leaves out the server's path prefix.
    async fn api(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        let body = body.map(|body| body.to_string().into_bytes()).unwrap_or_default();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let query = signed_query(SECRET, method, path, &body, now.try_into().unwrap());
        let response = reqwest::Client::new()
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

/// Opens `/_mesh` on `node` as `me` and handshakes, up to reading `Settled`.
async fn link_by_hand(node: &Node, me: &Identity) -> PeerSocket {
    let url = format!("ws://{}/_mesh", node.address);
    let (socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let mut socket = PeerSocket::from_tungstenite(socket);
    dial(&mut socket, me, Timing::fast().handshake_timeout).await.unwrap();
    assert_eq!(socket.recv_envelope().await.unwrap(), Some(Envelope::Settled));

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
        elapsed >= timing.liveness_timeout && elapsed <= timing.liveness_timeout + Duration::from_millis(500),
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
    let deadline = started + Duration::from_millis(1200);
    while node.get("/ready").await != StatusCode::OK {
        assert!(Instant::now() < deadline, "not ready by ready_after + 200 ms");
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

    let response = reqwest::get(format!("{}/ready", node.base)).await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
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
