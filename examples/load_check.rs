//! A load check of one reverb-mesh server (scaling off), to back the claim that `reverb:start` holds up in
//! production: many connections, some of them slow, a steady stream of events, optionally over TLS.
//!
//! It runs the server as a child process (the `app` example, so the server's CPUs and memory are its own and its
//! open-file limit is the one `reverb:start` raises), opens `--connections` WebSocket connections to it, spreads
//! them over 10 channels, makes 5% of them stop reading, publishes 1,000 events a second through the signed HTTP
//! API for 60 seconds, and prints the delivered events per second, the p50 and p99 delivery latency for the clients
//! that kept reading, and how many slow clients the server closed.
//!
//! ```text
//! cargo build --release --examples
//! cargo run --release --example load_check -- --connections 10000 [--tls]
//! ```
//!
//! The load generator shares the machine with the server, so its own CPU use counts against the result.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt as _, StreamExt as _};
use md5::{Digest as _, Md5};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

const APP_ID: &str = "load";
const APP_KEY: &str = "load-key";
const APP_SECRET: &str = "load-secret";
const CHANNELS: usize = 10;
const SLOW_PERCENT: usize = 5;
const P99_LIMIT: Duration = Duration::from_millis(250);
/// Latency histogram: 100 microsecond buckets up to 10 seconds; the last bucket is "slower".
const BUCKET: u64 = 100;
const BUCKETS: usize = 100_001;

struct Options {
    connections: usize,
    tls: bool,
    seconds: u64,
    rate: u64,
    /// Padding added to each event's data, in bytes.
    payload_bytes: usize,
    /// The receive buffer of each slow client, in bytes (0: the system's default).
    slow_rcvbuf: u32,
}

fn options(file_limit: u64) -> Options {
    let mut options = Options {
        connections: file_limit.saturating_sub(256) as usize,
        tls: false,
        seconds: 60,
        rate: 1000,
        payload_bytes: 0,
        slow_rcvbuf: 0,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut number = |name: &str| -> u64 {
            args.next()
                .and_then(|value| value.parse().ok())
                .unwrap_or_else(|| panic!("{name} needs a number"))
        };
        match arg.as_str() {
            "--connections" => options.connections = number("--connections") as usize,
            "--seconds" => options.seconds = number("--seconds"),
            "--rate" => options.rate = number("--rate"),
            "--payload-bytes" => options.payload_bytes = number("--payload-bytes") as usize,
            "--slow-rcvbuf" => options.slow_rcvbuf = number("--slow-rcvbuf") as u32,
            "--tls" => options.tls = true,
            other => panic!(
                "unknown option `{other}` (use --connections N, --tls, --seconds N, --rate N, --payload-bytes N, --slow-rcvbuf N)"
            ),
        }
    }
    options
}

/// Raises this process's open-file limit to the hard limit and returns it.
fn raise_file_limit() -> u64 {
    // SAFETY: both calls only read and write the limit on this stack.
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit), 0);
        limit.rlim_cur = limit.rlim_max;
        libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit);
        libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit);
        limit.rlim_cur
    }
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
type Boxed = Box<dyn Stream>;

#[derive(Clone)]
struct Dialer {
    address: SocketAddr,
    tls: Option<TlsConnector>,
}

impl Dialer {
    /// Connects with a receive buffer of `rcvbuf` bytes, or the system's default for 0.
    async fn connect(&self, rcvbuf: u32) -> std::io::Result<Boxed> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        if rcvbuf > 0 {
            socket.set_recv_buffer_size(rcvbuf)?;
        }
        let tcp = socket.connect(self.address).await?;
        tcp.set_nodelay(true)?;
        match &self.tls {
            None => Ok(Box::new(tcp)),
            Some(tls) => Ok(Box::new(
                tls.connect(ServerName::try_from("localhost").unwrap(), tcp).await?,
            )),
        }
    }
}

fn now_micros() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64
}

#[derive(Default)]
struct Shared {
    delivered: AtomicU64,
    /// Reading clients that lost their connection before the run ended.
    reading_closed: AtomicU64,
    publishing: AtomicBool,
    stop: AtomicBool,
    latency: Vec<AtomicU64>,
}

/// The `t` (microseconds since the epoch) a published event carries inside its string `data`.
fn stamp(text: &str) -> Option<u64> {
    let start = text.find("t\\\":")? + 4;
    let digits = &text[start..];
    digits[..digits.find(|c: char| !c.is_ascii_digit())?].parse().ok()
}

/// Opens one connection, subscribes it to its channel and returns it once the server confirms.
async fn open(
    dialer: &Dialer,
    channel: usize,
    rcvbuf: u32,
) -> Result<tokio_tungstenite::WebSocketStream<Boxed>, String> {
    let stream = dialer.connect(rcvbuf).await.map_err(|error| error.to_string())?;
    let scheme = if dialer.tls.is_some() { "wss" } else { "ws" };
    let url = format!("{scheme}://localhost:{}/app/{APP_KEY}", dialer.address.port());
    let config = WebSocketConfig::default()
        .read_buffer_size(8 * 1024)
        .write_buffer_size(0);
    let (mut socket, _) = tokio_tungstenite::client_async_with_config(url, stream, Some(config))
        .await
        .map_err(|error| error.to_string())?;
    let subscribe = format!(r#"{{"event":"pusher:subscribe","data":{{"channel":"load-{channel}"}}}}"#);
    socket.send(Message::text(subscribe)).await.map_err(|e| e.to_string())?;
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) if text.contains("subscription_succeeded") => return Ok(socket),
            Some(Ok(_)) => {}
            other => return Err(format!("no subscription_succeeded: {other:?}")),
        }
    }
}

/// A client that reads: records each delivery's latency, answers the server's pings, and notes if it is closed.
async fn read_loop(mut socket: tokio_tungstenite::WebSocketStream<Boxed>, shared: Arc<Shared>) {
    while let Some(message) = socket.next().await {
        let Ok(Message::Text(text)) = message else {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                break;
            }
            continue;
        };
        if text.contains("pusher:ping") {
            if socket
                .send(Message::text(r#"{"event":"pusher:pong","data":{}}"#))
                .await
                .is_err()
            {
                break;
            }
        } else if shared.publishing.load(Ordering::Relaxed)
            && let Some(sent) = stamp(&text)
        {
            let micros = now_micros().saturating_sub(sent);
            let bucket = ((micros / BUCKET) as usize).min(BUCKETS - 1);
            shared.latency[bucket].fetch_add(1, Ordering::Relaxed);
            shared.delivered.fetch_add(1, Ordering::Relaxed);
        }
        if shared.stop.load(Ordering::Relaxed) {
            return;
        }
    }
    if !shared.stop.load(Ordering::Relaxed) {
        shared.reading_closed.fetch_add(1, Ordering::Relaxed);
    }
}

/// A client that stopped reading. Holds the connection without touching it until the run is over, then drains what
/// the kernel buffered: it was closed if the stream ends (a close frame, end of stream, or an error) and open if
/// it only runs dry.
async fn slow_client(mut socket: tokio_tungstenite::WebSocketStream<Boxed>, shared: Arc<Shared>) -> bool {
    while !shared.stop.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    loop {
        match tokio::time::timeout(Duration::from_secs(2), socket.next()).await {
            Err(_) => return false,
            Ok(None | Some(Err(_) | Ok(Message::Close(_)))) => return true,
            Ok(Some(Ok(_))) => {}
        }
    }
}

/// One keep-alive HTTP connection that posts signed events.
async fn publisher(dialer: Dialer, per_second: u64, seconds: u64, offset: usize, payload: usize) -> u64 {
    let mut stream = dialer.connect(0).await.expect("publisher connects");
    let path = format!("/apps/{APP_ID}/events");
    let mut interval = tokio::time::interval(Duration::from_micros(1_000_000 / per_second));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let mut sent = 0u64;
    let mut buffer = vec![0u8; 4096];
    while Instant::now() < deadline {
        interval.tick().await;
        let channel = (sent as usize + offset) % CHANNELS;
        let data = format!(r#"{{"t":{},"pad":"{}"}}"#, now_micros(), "x".repeat(payload));
        let body =
            serde_json::json!({ "name": "tick", "channel": format!("load-{channel}"), "data": data }).to_string();
        let query = signed_query("POST", &path, body.as_bytes());
        let request = format!(
            "POST {path}?{query} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.expect("publish");
        // The response is small: headers, then a body of `{}`; read until the body arrives.
        let mut have = 0;
        loop {
            let read = stream.read(&mut buffer[have..]).await.expect("response");
            assert!(read > 0, "the server closed the publisher's connection");
            have += read;
            if let Some(end) = buffer[..have].windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buffer[..end]).to_lowercase();
                assert!(head.starts_with("http/1.1 200"), "publish failed: {head}");
                let length = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if have >= end + 4 + length {
                    break;
                }
            }
        }
        sent += 1;
    }
    sent
}

fn signed_query(method: &str, path: &str, body: &[u8]) -> String {
    let mut query = BTreeMap::from([
        ("auth_key", APP_KEY.to_owned()),
        ("auth_timestamp", (now_micros() / 1_000_000).to_string()),
        ("auth_version", "1.0".to_owned()),
        ("body_md5", hex::encode(Md5::digest(body))),
    ]);
    let canonical = query
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let signature = laravel_core::crypt::hmac::sign(APP_SECRET.as_bytes(), [format!("{method}\n{path}\n{canonical}")]);
    query.insert("auth_signature", signature);
    query
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        // SAFETY: signalling our own child.
        unsafe { libc::kill(self.0.id() as i32, libc::SIGINT) };
        let _ = self.0.wait();
    }
}

fn start_server(tls: bool) -> (Server, u16) {
    let port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let binary = std::env::current_exe().unwrap().with_file_name("app");
    assert!(
        binary.exists(),
        "build the example app first: cargo build --release --examples ({} is missing)",
        binary.display()
    );
    let testdata = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/server/testdata");
    let mut command = Command::new(binary);
    command
        .args(["reverb:start", "--host", "127.0.0.1", "--port", &port.to_string()])
        .env_remove("REVERB_SCALING")
        .env("APP_KEY", "base64:bG9hZC1jaGVjay1rZXktMzItYnl0ZXMtbG9uZyE=")
        .env("REVERB_APP_ID", APP_ID)
        .env("REVERB_APP_KEY", APP_KEY)
        .env("REVERB_APP_SECRET", APP_SECRET)
        .stdout(Stdio::null());
    if tls {
        command
            .env("REVERB_SERVER_TLS_CERT", testdata.join("localhost.pem"))
            .env("REVERB_SERVER_TLS_KEY", testdata.join("localhost-key.pem"));
    }
    (Server(command.spawn().expect("starts the app example")), port)
}

fn server_memory_kib(server: &Server) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{}/status", server.0.id())).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()
}

fn percentile(histogram: &[u64], total: u64, quantile: f64) -> Duration {
    let target = (total as f64 * quantile).ceil() as u64;
    let mut seen = 0;
    for (bucket, count) in histogram.iter().enumerate() {
        seen += count;
        if seen >= target {
            return Duration::from_micros((bucket as u64 + 1) * BUCKET);
        }
    }
    Duration::ZERO
}

#[tokio::main]
async fn main() {
    let limit = raise_file_limit();
    let options = options(limit);
    println!(
        "load check: {} connections ({}), {} events/s for {} s, open-file limit {limit}",
        options.connections,
        if options.tls { "TLS" } else { "plain" },
        options.rate,
        options.seconds
    );

    let (server, port) = start_server(options.tls);
    let address: SocketAddr = ([127, 0, 0, 1], port).into();
    for _ in 0..100 {
        if TcpStream::connect(address).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let tls = options.tls.then(|| {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut roots = rustls::RootCertStore::empty();
        let ca = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/server/testdata/ca.pem");
        for certificate in CertificateDer::pem_file_iter(ca).unwrap() {
            roots.add(certificate.unwrap()).unwrap();
        }
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        TlsConnector::from(Arc::new(config))
    });
    let dialer = Dialer { address, tls };

    let shared = Arc::new(Shared {
        latency: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect(),
        ..Shared::default()
    });

    // Connect everyone, a few hundred handshakes at a time. Every 20th connection is slow (5%).
    let started = Instant::now();
    let permits = Arc::new(Semaphore::new(256));
    let mut opening = Vec::with_capacity(options.connections);
    for index in 0..options.connections {
        let (dialer, shared, permits) = (dialer.clone(), shared.clone(), permits.clone());
        let slow = index % 100 < SLOW_PERCENT;
        opening.push(tokio::spawn(async move {
            let permit = permits.acquire().await.unwrap();
            let mut last = String::new();
            for _ in 0..5 {
                match open(&dialer, index % CHANNELS, if slow { options.slow_rcvbuf } else { 0 }).await {
                    Ok(socket) => {
                        drop(permit);
                        let task = if slow {
                            tokio::spawn(slow_client(socket, shared))
                        } else {
                            tokio::spawn(async move {
                                read_loop(socket, shared).await;
                                false
                            })
                        };
                        return Some((slow, task));
                    }
                    Err(error) => {
                        last = error;
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
            }
            eprintln!("connection {index} failed: {last}");
            None
        }));
    }
    let mut slow_tasks = Vec::new();
    let mut reading = 0usize;
    for task in opening {
        if let Some((slow, task)) = task.await.unwrap() {
            if slow {
                slow_tasks.push(task);
            } else {
                reading += 1;
            }
        }
    }
    let connected = slow_tasks.len() + reading;
    println!(
        "connected {connected} of {} in {:.1} s ({} reading, {} slow); server memory {} MiB",
        options.connections,
        started.elapsed().as_secs_f64(),
        reading,
        slow_tasks.len(),
        server_memory_kib(&server).unwrap_or(0) / 1024
    );

    // Slow clients stop reading from here on (their tasks only sleep). Publish.
    shared.publishing.store(true, Ordering::Relaxed);
    let publishers: Vec<_> = (0..4)
        .map(|offset| {
            tokio::spawn(publisher(
                dialer.clone(),
                options.rate / 4,
                options.seconds,
                offset,
                options.payload_bytes,
            ))
        })
        .collect();
    let mut last = 0;
    for second in 1..=options.seconds {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let total = shared.delivered.load(Ordering::Relaxed);
        if second % 5 == 0 {
            println!("  t={second:>3}s delivered {:>9}/s", total - last);
        }
        last = total;
    }
    let mut published = 0;
    for publisher in publishers {
        published += publisher.await.unwrap();
    }
    // Let the last events land, then stop counting.
    tokio::time::sleep(Duration::from_secs(2)).await;
    shared.publishing.store(false, Ordering::Relaxed);
    let memory = server_memory_kib(&server).unwrap_or(0) / 1024;
    shared.stop.store(true, Ordering::Relaxed);

    let mut slow_closed = 0;
    for task in &mut slow_tasks {
        if task.await.unwrap() {
            slow_closed += 1;
        }
    }

    let histogram: Vec<u64> = shared.latency.iter().map(|b| b.load(Ordering::Relaxed)).collect();
    let delivered = shared.delivered.load(Ordering::Relaxed);
    let p50 = percentile(&histogram, delivered, 0.50);
    let p99 = percentile(&histogram, delivered, 0.99);
    let reading_closed = shared.reading_closed.load(Ordering::Relaxed);

    println!(
        "published {published} events; delivered {delivered} ({} per second on average)",
        delivered / options.seconds
    );
    println!("delivery latency for reading clients: p50 {p50:?}, p99 {p99:?} (buckets of {BUCKET} us)");
    println!(
        "slow clients closed by the server: {slow_closed} of {}",
        slow_tasks.len()
    );
    println!("reading clients closed: {reading_closed} of {reading}");
    println!("server memory at the end of publishing: {memory} MiB");
    let pass = p99 < P99_LIMIT && reading_closed == 0 && delivered > 0;
    println!(
        "PASS condition (reading clients' p99 < {P99_LIMIT:?}, no reading client closed, and something delivered): {}",
        if pass { "PASS" } else { "FAIL" }
    );
    drop(server);
    if !pass {
        std::process::exit(1);
    }
}
